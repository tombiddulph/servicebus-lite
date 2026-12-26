using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.Components;
using Microsoft.AspNetCore.Components.Web;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using ServiceBusLite.Explorer;
using ServiceBusLite.Explorer.Host;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
using Xunit;

namespace ServiceBusLite.Explorer.Host.Tests;

public sealed class ReceiverObservationApiTests
{
    private const string Api = "/$explorer/api/v1/";

    [Fact]
    public async Task Explorer_host_exposes_receiver_counts_and_waiting_entities_and_validates_queries()
    {
        var now = new DateTimeOffset(2026, 7, 1, 18, 0, 0, TimeSpan.Zero);
        var reader = new ObservationReader(now);
        var instance = $"eh-{Guid.NewGuid():N}"[..16];
        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = instance,
            Reader = reader
        });
        await using var host = await ExplorerHostServer.StartAsync(new ExplorerHostOptions
        {
            Port = 0,
            LocalManagement = new LocalManagementClientOptions { Instance = instance }
        });
        using var http = new HttpClient { BaseAddress = host.Endpoint };

        var counts = await http.GetFromJsonAsync<JsonElement>(
            Api + $"counts?kind=Queue&name=attached&instanceId={reader.Attached.Id.InstanceId}");
        Assert.Equal(2, counts.GetProperty("active").GetInt32());
        Assert.Equal(1, counts.GetProperty("attachedReceivers").GetInt32());
        Assert.Equal(0, counts.GetProperty("sessionReceivers").GetInt32());
        Assert.Equal(0L, counts.GetProperty("availableCredit").GetInt64());
        Assert.False(counts.GetProperty("requiresSession").GetBoolean());
        Assert.Equal("Active", counts.GetProperty("status").GetString());

        var waiting = await http.GetFromJsonAsync<JsonElement>(Api + "waiting-entities");
        Assert.Equal(3, waiting.GetProperty("totalWaiting").GetInt32());
        var items = waiting.GetProperty("items").EnumerateArray().ToArray();
        Assert.Equal(["labels", "sessions", "paused"],
            items.Select(item => item.GetProperty("id").GetProperty("name").GetString()));
        Assert.True(items[1].GetProperty("requiresSession").GetBoolean());
        Assert.True(items[2].GetProperty("isPaused").GetBoolean());

        var activeOnly = await http.GetFromJsonAsync<JsonElement>(
            Api + "waiting-entities?includePaused=false&includeSessionEntities=false&limit=10");
        var only = Assert.Single(activeOnly.GetProperty("items").EnumerateArray());
        Assert.Equal("labels", only.GetProperty("id").GetProperty("name").GetString());

        foreach (var bad in new[]
                 {
                     "waiting-entities?kind=Topic",
                     "waiting-entities?kind=Queue&topic=events",
                     "waiting-entities?limit=51",
                     "waiting-entities?unknown=1"
                 })
        {
            using var response = await http.GetAsync(Api + bad);
            Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        }
    }

    [Fact]
    public async Task Explorer_components_render_receiver_counts_credit_ages_sessions_and_paused_status()
    {
        var now = new DateTimeOffset(2026, 7, 1, 18, 0, 0, TimeSpan.Zero);
        var reader = new ObservationReader(now);
        await using var services = new ServiceCollection()
            .AddLogging()
            .AddSingleton<IManagementReader>(reader)
            .BuildServiceProvider();
        await using var renderer = new HtmlRenderer(services, services.GetRequiredService<ILoggerFactory>());

        var tableHtml = await renderer.Dispatcher.InvokeAsync(async () =>
            (await renderer.RenderComponentAsync<EntityTable>()).ToHtmlString());

        Assert.Contains("Receivers", tableHtml, StringComparison.Ordinal);
        Assert.Contains("Credit", tableHtml, StringComparison.Ordinal);
        Assert.Contains("Oldest active", tableHtml, StringComparison.Ordinal);
        Assert.Contains("Last settlement", tableHtml, StringComparison.Ordinal);
        Assert.Contains("0 (paused: ReceiveDisabled)", tableHtml, StringComparison.Ordinal);
        Assert.Contains("0 (session-enabled)", tableHtml, StringComparison.Ordinal);
        Assert.Contains("1 session", tableHtml, StringComparison.Ordinal);
        Assert.Contains("5m 0s", tableHtml, StringComparison.Ordinal);
        Assert.Contains("17:59:20 UTC", tableHtml, StringComparison.Ordinal);
        Assert.DoesNotContain("unhealthy", tableHtml, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("127.0.0.1", tableHtml, StringComparison.Ordinal);

        // Render the Entities page through the real Explorer host so query parameters bind end-to-end.
        var instance = $"ui-{Guid.NewGuid():N}"[..16];
        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = instance,
            Reader = reader
        });
        await using var host = await ExplorerHostServer.StartAsync(new ExplorerHostOptions
        {
            Port = 0,
            LocalManagement = new LocalManagementClientOptions { Instance = instance }
        });
        using var http = new HttpClient { BaseAddress = host.Endpoint };
        var entityHtml = await http.GetStringAsync(
            $"/$explorer/entities?queue=attached&instance={reader.Attached.Id.InstanceId}");

        Assert.Contains("Attached receivers", entityHtml, StringComparison.Ordinal);
        Assert.Contains("Available credit", entityHtml, StringComparison.Ordinal);
        Assert.Contains("Oldest active", entityHtml, StringComparison.Ordinal);
        Assert.Contains("Last settlement", entityHtml, StringComparison.Ordinal);
        Assert.Contains("17:59:20 UTC", entityHtml, StringComparison.Ordinal);
        Assert.DoesNotContain("unhealthy", entityHtml, StringComparison.OrdinalIgnoreCase);
    }

    private sealed class ObservationReader : IManagementReader
    {
        private readonly DateTimeOffset _now;
        private readonly EntitySummary[] _queues;
        private readonly Dictionary<EntityId, MessageCounts> _counts = [];

        public EntitySummary Attached { get; }

        public ObservationReader(DateTimeOffset now)
        {
            _now = now;
            var labels = new EntitySummary(new(EntityKind.Queue, "labels", Guid.NewGuid()),
                false, true, true, true, new(Status: "Active"), RequiresSession: false);
            var sessions = new EntitySummary(new(EntityKind.Queue, "sessions", Guid.NewGuid()),
                false, true, true, true, new(Status: "Active"), RequiresSession: true);
            var activeSession = new EntitySummary(new(EntityKind.Queue, "sessions-busy", Guid.NewGuid()),
                false, true, true, true, new(Status: "Active"), RequiresSession: true);
            var paused = new EntitySummary(new(EntityKind.Queue, "paused", Guid.NewGuid()),
                false, true, true, false, new(Status: "ReceiveDisabled"), RequiresSession: false);
            Attached = new EntitySummary(new(EntityKind.Queue, "attached", Guid.NewGuid()),
                false, true, true, true, new(Status: "Active"), RequiresSession: false);
            _queues = [labels, sessions, activeSession, paused, Attached];

            _counts[labels.Id] = new(3, 0, 0, 0, 0, now,
                AttachedReceivers: 0, SessionReceivers: 0, AvailableCredit: 0,
                OldestActiveEnqueuedAt: now.AddMinutes(-5), LastSettledAt: null,
                RequiresSession: false, Status: "Active");
            _counts[sessions.Id] = new(1, 0, 0, 0, 0, now,
                AttachedReceivers: 0, SessionReceivers: 0, AvailableCredit: 0,
                OldestActiveEnqueuedAt: now.AddMinutes(-2), LastSettledAt: null,
                RequiresSession: true, Status: "Active");
            _counts[activeSession.Id] = new(1, 0, 0, 0, 0, now,
                AttachedReceivers: 1, SessionReceivers: 1, AvailableCredit: 4,
                OldestActiveEnqueuedAt: now.AddSeconds(-30), LastSettledAt: now.AddSeconds(-10),
                RequiresSession: true, Status: "Active");
            _counts[paused.Id] = new(4, 0, 0, 0, 0, now,
                AttachedReceivers: 0, SessionReceivers: 0, AvailableCredit: 0,
                OldestActiveEnqueuedAt: now.AddMinutes(-8), LastSettledAt: null,
                RequiresSession: false, Status: "ReceiveDisabled");
            _counts[Attached.Id] = new(2, 0, 0, 0, 0, now,
                AttachedReceivers: 1, SessionReceivers: 0, AvailableCredit: 0,
                OldestActiveEnqueuedAt: now.AddMinutes(-1), LastSettledAt: now.AddSeconds(-40),
                RequiresSession: false, Status: "Active");
        }

        public Task<BrokerSummary> GetBrokerAsync(CancellationToken cancellationToken) =>
            Task.FromResult(new BrokerSummary(true, "test", "in-memory", _now));

        public Task<EntityPage> ListEntitiesAsync(EntityQuery query, CancellationToken cancellationToken) =>
            Task.FromResult(query.Kind == EntityKind.Queue ? new EntityPage(_queues) : new EntityPage([]));

        public Task<MessageCounts> GetCountsAsync(EntityId entity, CancellationToken cancellationToken) =>
            _counts.TryGetValue(entity, out var counts)
                ? Task.FromResult(counts)
                : throw new ManagementException(ManagementError.NotFound, "Missing entity.");

        public Task<MessagePage> ListMessagesAsync(MessageQuery query, CancellationToken cancellationToken) =>
            Task.FromResult(new MessagePage([]));

        public Task<MessageDetail> GetMessageAsync(MessageKey key, CancellationToken cancellationToken) =>
            throw new NotSupportedException();
    }
}
