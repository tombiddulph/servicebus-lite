using System.Net;
using System.Net.Http.Json;
using System.Reflection;
using System.Text.Json;
using Microsoft.AspNetCore.Components;
using Microsoft.AspNetCore.Components.Web;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.JSInterop;
using ServiceBusLite.Diagnostics;
using ServiceBusLite.Explorer;
using ServiceBusLite.Explorer.Host;
using ServiceBusLite.Fixtures;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
using ServiceBusLite.Management.Tests;
using Xunit;

namespace ServiceBusLite.Explorer.Host.Tests;

public sealed class ExplorerPerformanceAndConcurrencyTests
{
    private const string Api = "/$explorer/api/v1/";

    [Fact]
    public async Task Concurrent_stateless_http_counts_and_health_requests_succeed_without_503_storms()
    {
        var services = new LocalTestServices();
        var instance = $"conc-{Guid.NewGuid():N}"[..16];
        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = instance,
            Reader = services
        });
        await using var host = await ExplorerHostServer.StartAsync(new ExplorerHostOptions
        {
            Port = 0,
            LocalManagement = new LocalManagementClientOptions { Instance = instance }
        });
        using var handler = new SocketsHttpHandler { MaxConnectionsPerServer = 128 };
        using var http = new HttpClient(handler) { BaseAddress = host.Endpoint };

        var countsPath = Api + $"counts?kind=Queue&name=orders&instanceId={ManagementExamples.Orders.InstanceId}";
        var countsTasks = Enumerable.Range(0, 80).Select(_ => http.GetAsync(countsPath)).ToArray();
        var healthTasks = Enumerable.Range(0, 80).Select(_ => http.GetAsync("/health")).ToArray();

        var countsResponses = await Task.WhenAll(countsTasks);
        var healthResponses = await Task.WhenAll(healthTasks);

        foreach (var response in countsResponses)
        {
            using (response)
            {
                Assert.Equal(HttpStatusCode.OK, response.StatusCode);
                using var json = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
                Assert.Equal(2, json.RootElement.GetProperty("active").GetInt32());
            }
        }

        foreach (var response in healthResponses)
        {
            using (response)
            {
                Assert.Equal(HttpStatusCode.OK, response.StatusCode);
                Assert.Equal("""{"ready":true}""", await response.Content.ReadAsStringAsync());
            }
        }
    }

    [Fact]
    public async Task Shared_http_client_recovers_automatically_after_idle_server_disconnect()
    {
        var services = new LocalTestServices();
        var instance = $"idle-{Guid.NewGuid():N}"[..16];
        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = instance,
            Reader = services,
            IdleTimeout = TimeSpan.FromMilliseconds(250)
        });
        await using var host = await ExplorerHostServer.StartAsync(new ExplorerHostOptions
        {
            Port = 0,
            LocalManagement = new LocalManagementClientOptions { Instance = instance }
        });
        using var http = new HttpClient { BaseAddress = host.Endpoint };

        using (var first = await http.GetAsync("/health"))
        {
            Assert.Equal(HttpStatusCode.OK, first.StatusCode);
        }

        await Task.Delay(500);

        using (var second = await http.GetAsync("/health"))
        {
            Assert.Equal(HttpStatusCode.OK, second.StatusCode);
        }

        var counts = await http.GetFromJsonAsync<JsonElement>(
            Api + $"counts?kind=Queue&name=orders&instanceId={ManagementExamples.Orders.InstanceId}");
        Assert.Equal(2, counts.GetProperty("active").GetInt32());
    }

    [Fact]
    public async Task ScopedManagementClient_connects_asynchronously_and_supports_scoped_metrics()
    {
        var services = new LocalTestServices();
        var instance = $"scm-{Guid.NewGuid():N}"[..16];
        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = instance,
            Reader = services
        });
        await using var client = new ScopedManagementClient(new LocalManagementClientOptions { Instance = instance });

        var calls = Enumerable.Range(0, 16)
            .Select(_ => client.GetCountsAsync(ManagementExamples.Orders, default))
            .ToArray();
        var results = await Task.WhenAll(calls);
        Assert.All(results, counts => Assert.Equal(2, counts.Active));

        var snapshot = await client.GetMetricsAsync(
            new LocalMetricsQuery(WindowMinutes: 15, EntityScope: null, ScopeFiltered: true), default);
        Assert.Equal(15, snapshot.WindowMinutes);
        Assert.Single(snapshot.Samples);
        Assert.Null(snapshot.Samples[0].Entities);
        Assert.Equal(ManagementExamples.Orders, Assert.Single(snapshot.AvailableEntities!));
    }

    [Fact]
    public async Task Explorer_pages_use_batched_counts_and_avoid_N_plus_1_GetCountsAsync_calls()
    {
        var reader = new CountingBatchReader(queueCount: 150, populateInlineCounts: true);
        await using var services = new ServiceCollection()
            .AddLogging()
            .AddSingleton<IManagementReader>(reader)
            .BuildServiceProvider();

        // BacklogPage fetches up to 4 entity pages (3 queue pages x 8 + 1 empty topic page = 24 rows) with 0 GetCountsAsync calls.
        var backlog = await BacklogPage.LoadAsync(reader, null, default);
        Assert.Equal(24, backlog.Rows.Count);
        Assert.Equal(0, reader.GetCountsCalls);
        Assert.Equal(4, reader.ListEntitiesCalls);

        // EntityTable should render 20 queues with 1 ListEntitiesAsync call and 0 GetCountsAsync calls.
        reader.ResetCounts();
        await using var renderer = new HtmlRenderer(services, services.GetRequiredService<ILoggerFactory>());
        var tableHtml = await renderer.Dispatcher.InvokeAsync(async () =>
            (await renderer.RenderComponentAsync<EntityTable>()).ToHtmlString());
        Assert.Contains("queue-000", tableHtml, StringComparison.Ordinal);
        Assert.Equal(1, reader.ListEntitiesCalls);
        Assert.Equal(0, reader.GetCountsCalls);

        // Dependencies should scan 150 queues + topics in a single pass with 0 GetCountsAsync calls.
        reader.ResetCounts();
        var depsHtml = await renderer.Dispatcher.InvokeAsync(async () =>
            (await renderer.RenderComponentAsync<Dependencies>()).ToHtmlString());
        Assert.Contains("queue-000", depsHtml, StringComparison.Ordinal);
        Assert.Equal(0, reader.GetCountsCalls);
        Assert.Equal(3, reader.ListEntitiesCalls); // 2 queue pages (100 + 50) + 1 empty topic page
    }

    [Fact]
    public async Task Metrics_page_requests_scoped_metrics_asynchronously()
    {
        var metricReader = new RecordingMetricReader();
        await using var services = new ServiceCollection()
            .AddLogging()
            .AddSingleton<IMetricReader>(metricReader)
            .AddSingleton<IJSRuntime>(new NoOpJsRuntime())
            .BuildServiceProvider();
        await using var renderer = new HtmlRenderer(services, services.GetRequiredService<ILoggerFactory>());

        var html = await renderer.Dispatcher.InvokeAsync(async () =>
            (await renderer.RenderComponentAsync<Metrics>()).ToHtmlString());

        Assert.Contains("Last sample:", html, StringComparison.Ordinal);
        Assert.Contains("orders", html, StringComparison.Ordinal);
        var query = Assert.Single(metricReader.Queries);
        Assert.True(query.ScopeFiltered);
        Assert.Null(query.EntityScope);
        Assert.Null(query.SinceUtc);
    }

    [Fact]
    public async Task Dependencies_recovers_after_management_server_restarts()
    {
        var instance = $"deprec-{Guid.NewGuid():N}"[..16];
        var clientOptions = new LocalManagementClientOptions
        {
            Instance = instance,
            ConnectTimeout = TimeSpan.FromSeconds(1)
        };
        var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = instance,
            Reader = new SingleQueueReader("before-000", "target-before"),
            ActivityReader = new StaticActivityReader("before-worker", "before-000")
        });

        try
        {
            var activator = new CapturingComponentActivator();
            await using var rootServices = new ServiceCollection()
                .AddLogging()
                .AddSingleton<IComponentActivator>(activator)
                .AddScoped(_ => new ScopedManagementClient(clientOptions))
                .AddScoped<ReaderOnlyManagement>()
                .AddScoped<IManagementReader>(services => services.GetRequiredService<ReaderOnlyManagement>())
                .AddScoped<IActivityReader>(services => services.GetRequiredService<ScopedManagementClient>())
                .AddSingleton<IExplorerCapabilitySource>(new ReaderAndActivityCapabilities())
                .BuildServiceProvider(validateScopes: true);

            // Simulate a long-lived Blazor circuit scope whose Dependencies component survives broker restarts.
            await using var circuitScope = rootServices.CreateAsyncScope();
            await using var renderer = new HtmlRenderer(
                circuitScope.ServiceProvider,
                circuitScope.ServiceProvider.GetRequiredService<ILoggerFactory>());

            var root = await renderer.Dispatcher.InvokeAsync(() => renderer.RenderComponentAsync<Dependencies>());
            var initialHtml = await renderer.Dispatcher.InvokeAsync(root.ToHtmlString);
            Assert.Contains("before-000", initialHtml, StringComparison.Ordinal);
            Assert.Contains("target-before", initialHtml, StringComparison.Ordinal);
            Assert.Contains("before-worker", initialHtml, StringComparison.Ordinal);
            Assert.DoesNotContain("Could not refresh dependencies.", initialHtml, StringComparison.Ordinal);

            var component = Assert.IsType<Dependencies>(activator.LastComponent);
            var refreshMethod = typeof(Dependencies).GetMethod("RefreshAsync", BindingFlags.Instance | BindingFlags.NonPublic);
            Assert.NotNull(refreshMethod);
            var refresh = refreshMethod.CreateDelegate<Func<Task>>(component);

            await server.DisposeAsync();

            await renderer.Dispatcher.InvokeAsync(() =>
                ((IHandleEvent)component).HandleEventAsync(new EventCallbackWorkItem(refresh), null));
            var failedHtml = await renderer.Dispatcher.InvokeAsync(root.ToHtmlString);
            Assert.Contains("Could not refresh dependencies.", failedHtml, StringComparison.Ordinal);
            Assert.DoesNotContain("before-000", failedHtml, StringComparison.Ordinal);

            server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
            {
                Enabled = true,
                Instance = instance,
                Reader = new SingleQueueReader("after-000", "target-after"),
                ActivityReader = new StaticActivityReader("after-worker", "after-000")
            });

            await renderer.Dispatcher.InvokeAsync(() =>
                ((IHandleEvent)component).HandleEventAsync(new EventCallbackWorkItem(refresh), null));
            var recoveredHtml = await renderer.Dispatcher.InvokeAsync(root.ToHtmlString);
            Assert.Contains("after-000", recoveredHtml, StringComparison.Ordinal);
            Assert.Contains("target-after", recoveredHtml, StringComparison.Ordinal);
            Assert.Contains("after-worker", recoveredHtml, StringComparison.Ordinal);
            Assert.DoesNotContain("before-000", recoveredHtml, StringComparison.Ordinal);
            Assert.DoesNotContain("Could not refresh dependencies.", recoveredHtml, StringComparison.Ordinal);
        }
        finally
        {
            await server.DisposeAsync();
        }
    }

    private sealed class CapturingComponentActivator : IComponentActivator
    {
        public IComponent? LastComponent { get; private set; }

        public IComponent CreateInstance(Type componentType)
        {
            var instance = (IComponent)Activator.CreateInstance(componentType)!;
            LastComponent = instance;
            return instance;
        }
    }

    private sealed class ReaderAndActivityCapabilities : IExplorerCapabilitySource
    {
        public bool Supports(Type serviceType) =>
            serviceType == typeof(IManagementReader) || serviceType == typeof(IActivityReader);
    }

    private sealed class SingleQueueReader(string queueName, string forwardTo) : IManagementReader
    {
        private readonly DateTimeOffset _now = new(2026, 7, 1, 18, 0, 0, TimeSpan.Zero);

        public Task<BrokerSummary> GetBrokerAsync(CancellationToken cancellationToken) =>
            Task.FromResult(new BrokerSummary(true, "test", "in-memory", _now));

        public Task<EntityPage> ListEntitiesAsync(EntityQuery query, CancellationToken cancellationToken)
        {
            if (query.Kind != EntityKind.Queue || !string.IsNullOrEmpty(query.Continuation))
            {
                return Task.FromResult(new EntityPage([]));
            }

            if (!string.IsNullOrEmpty(query.Search) &&
                !queueName.Contains(query.Search, StringComparison.OrdinalIgnoreCase))
            {
                return Task.FromResult(new EntityPage([]));
            }

            var entity = new EntitySummary(
                new EntityId(EntityKind.Queue, queueName, Guid.Empty),
                false, true, true, true,
                new EntitySettings(Status: "Active"),
                ForwardTo: forwardTo,
                Counts: query.IncludeCounts ? new MessageCounts(0, 0, 0, 0, 0, _now) : null);
            return Task.FromResult(new EntityPage([entity]));
        }

        public Task<MessageCounts> GetCountsAsync(EntityId entity, CancellationToken cancellationToken) =>
            Task.FromResult(new MessageCounts(0, 0, 0, 0, 0, _now));

        public Task<MessagePage> ListMessagesAsync(MessageQuery query, CancellationToken cancellationToken) =>
            Task.FromResult(new MessagePage([]));

        public Task<MessageDetail> GetMessageAsync(MessageKey key, CancellationToken cancellationToken) =>
            throw new NotSupportedException();
    }

    private sealed class StaticActivityReader(string workerLabel, string entityPath) : IActivityReader
    {
        private readonly DateTimeOffset _now = DateTimeOffset.UtcNow;

        public ActivityStatus GetActivityStatus() => new(Guid.Empty, 0, 0, false);

        public ActivityPage ReadActivity(ActivityQuery query) => new([], null);

        public ConnectionActivity GetConnections() =>
            new(
                [new ActivityConnection(1, null, _now, _now, workerLabel)],
                1,
                [new ActivityLink(1, 1, 1, "Receiver", entityPath, _now, 1)],
                false);

        public MissingEntitiesSnapshot GetMissingEntities() => new([], false, 128);

        public byte[]? ReadCapturedBody(Guid brokerInstanceId, long position) => null;

        public MessageTraceResult TraceMessage(MessageTraceQuery query) =>
            throw new NotSupportedException();

        public DeadLetterDeliveryHistory GetDeadLetterDeliveryHistory(DeadLetterDeliveryQuery query) =>
            throw new NotSupportedException();
    }

    private sealed class CountingBatchReader : IManagementReader
    {
        private readonly EntitySummary[] _queues;
        private readonly bool _populateInlineCounts;
        private readonly DateTimeOffset _now = new(2026, 7, 1, 18, 0, 0, TimeSpan.Zero);

        public int ListEntitiesCalls { get; private set; }
        public int GetCountsCalls { get; private set; }

        public CountingBatchReader(int queueCount, bool populateInlineCounts)
        {
            _populateInlineCounts = populateInlineCounts;
            _queues = [.. Enumerable.Range(0, queueCount)
                .Select(i => new EntitySummary(
                    new EntityId(EntityKind.Queue, $"queue-{i:D3}", Guid.NewGuid()),
                    false, true, true, true,
                    new EntitySettings(Status: "Active"),
                    ForwardTo: i % 10 == 0 ? $"sink-{i:D3}" : null))];
        }

        public void ResetCounts()
        {
            ListEntitiesCalls = 0;
            GetCountsCalls = 0;
        }

        public Task<BrokerSummary> GetBrokerAsync(CancellationToken cancellationToken) =>
            Task.FromResult(new BrokerSummary(true, "test", "in-memory", _now));

        public Task<EntityPage> ListEntitiesAsync(EntityQuery query, CancellationToken cancellationToken)
        {
            ListEntitiesCalls++;
            if (query.Kind != EntityKind.Queue)
            {
                return Task.FromResult(new EntityPage([]));
            }

            var filtered = _queues
                .Where(e => (string.IsNullOrEmpty(query.Search) ||
                        e.Id.Name.Contains(query.Search, StringComparison.OrdinalIgnoreCase))
                    && StringComparer.OrdinalIgnoreCase.Compare(e.Id.Name, query.Continuation) > 0)
                .Take(query.Limit + 1)
                .ToArray();
            var hasMore = filtered.Length > query.Limit;
            var items = hasMore ? filtered[..^1] : filtered;
            if (query.IncludeCounts && _populateInlineCounts)
            {
                items = [.. items.Select(e => e with { Counts = MakeCounts() })];
            }

            return Task.FromResult(hasMore ? new EntityPage(items, items[^1].Id.Name) : new EntityPage(items));
        }

        public Task<MessageCounts> GetCountsAsync(EntityId entity, CancellationToken cancellationToken)
        {
            GetCountsCalls++;
            return Task.FromResult(MakeCounts());
        }

        public Task<MessagePage> ListMessagesAsync(MessageQuery query, CancellationToken cancellationToken) =>
            Task.FromResult(new MessagePage([]));

        public Task<MessageDetail> GetMessageAsync(MessageKey key, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        private MessageCounts MakeCounts() =>
            new(1, 0, 0, 0, 0, _now, AttachedReceivers: 1, SessionReceivers: 0, AvailableCredit: 4,
                RequiresSession: false, Status: "Active");
    }

    private sealed class RecordingMetricReader : IMetricReader
    {
        private readonly Guid _brokerId = Guid.NewGuid();
        public List<LocalMetricsQuery> Queries { get; } = [];

        public LocalMetricSnapshot GetMetrics(int windowMinutes = 1) =>
            GetMetrics(new LocalMetricsQuery(windowMinutes));

        public LocalMetricSnapshot GetMetrics(LocalMetricsQuery query)
        {
            Queries.Add(query);
            var sample = new LocalMetricSample(
                ManagementExamples.Now,
                new MetricRates(1, 0, 1, 1, 0, 0, 0, 1, 1, 1),
                new MetricGauges(Active: 2, MainDepth: 2, Connections: 1, Links: 1, WorkingSetBytes: 1024));
            return new LocalMetricSnapshot(
                query.WindowMinutes, 0.2, [sample],
                AvailableEntities: [ManagementExamples.Orders],
                BrokerInstanceId: _brokerId);
        }

        public Task<LocalMetricSnapshot> GetMetricsAsync(LocalMetricsQuery query, CancellationToken cancellationToken = default) =>
            Task.FromResult(GetMetrics(query));
    }

    private sealed class NoOpJsRuntime : IJSRuntime
    {
        public ValueTask<TValue> InvokeAsync<TValue>(string identifier, object?[]? args) =>
            ValueTask.FromResult(default(TValue)!);

        public ValueTask<TValue> InvokeAsync<TValue>(string identifier, CancellationToken cancellationToken, object?[]? args) =>
            ValueTask.FromResult(default(TValue)!);
    }
}
