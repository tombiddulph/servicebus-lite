using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using Microsoft.Azure.Amqp.Framing;
using Microsoft.Azure.Amqp.Sasl;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
using Xunit;

namespace ServiceBusLite.Mcp.Tests;

public sealed class McpWaitingEntitiesTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(20);

    private const string LabelsConfigJson = """
        {
          "UserConfig": {
            "Namespaces": [{
              "Name": "mcp-labels",
              "Queues": [
                { "Name": "labels" },
                { "Name": "idle-labels" },
                { "Name": "session-labels", "Properties": { "RequiresSession": true } },
                { "Name": "paused-labels", "Properties": { "Status": "ReceiveDisabled" } }
              ],
              "Topics": [
                {
                  "Name": "dispatch",
                  "Subscriptions": [
                    { "Name": "warehouse" }
                  ]
                }
              ]
            }]
          }
        }
        """;

    [Fact]
    public async Task List_waiting_entities_and_counts_track_attach_credit_loss_detach_reconnect_without_receiving()
    {
        var clock = new McpClock(new DateTimeOffset(2026, 7, 1, 20, 0, 0, TimeSpan.Zero));
        using var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse(LabelsConfigJson), _ => { });
        var port = FreePort();
        using var amqp = new AmqpHost(port, store, timeProvider: clock);
        amqp.Start();
        var reader = amqp.CreateManagementReader(configFile: true);
        var sender = (IMessageSender)reader;

        var queues = (await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items;
        var labelsId = queues.Single(q => q.Id.Name == "labels").Id;
        var sessionLabelsId = queues.Single(q => q.Id.Name == "session-labels").Id;
        var pausedLabelsId = queues.Single(q => q.Id.Name == "paused-labels").Id;
        var dispatchId = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Topic), default)).Items).Id;

        await sender.SendAsync(new(labelsId, "job-1"u8.ToArray(), MessageId: "lbl-1"), default);
        await sender.SendAsync(new(sessionLabelsId, "s-job-1"u8.ToArray(), SessionId: "printer-1"), default);
        await sender.SendAsync(new(pausedLabelsId, "p-job-1"u8.ToArray()), default);
        await sender.SendAsync(new(dispatchId, "sub-job-1"u8.ToArray()), default);
        clock.Advance(TimeSpan.FromSeconds(42));

        var instance = "sbl-wait-" + Guid.NewGuid().ToString("N")[..12];
        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = instance,
            Reader = reader
        });
        await using var host = await McpHost.StartAsync(instance);

        // 1. Initial read: all 4 entities with active messages and 0 receivers appear; non-destructive.
        var initialCall = await host.CallToolAsync("list_waiting_entities", new Dictionary<string, object?>())
            .WaitAsync(Timeout);
        Assert.InRange(McpDiagnostics.SerializedLength(initialCall), 1, 32 * 1024);
        var initial = McpDiagnostics.AssertSuccess(initialCall);
        Assert.Equal(4, initial.GetProperty("totalWaiting").GetInt32());
        Assert.False(initial.GetProperty("truncated").GetBoolean());
        Assert.Contains("polling", initial.GetProperty("note").GetString(), StringComparison.OrdinalIgnoreCase);

        var items = initial.GetProperty("items").EnumerateArray().ToArray();
        var labelsItem = McpDiagnostics.ObjectInArray(initial.GetProperty("items"), "name", "labels");
        Assert.Equal(1, labelsItem.GetProperty("active").GetInt32());
        Assert.Equal(0, labelsItem.GetProperty("attachedReceivers").GetInt32());
        Assert.Equal(42d, labelsItem.GetProperty("oldestActiveAgeSeconds").GetDouble());
        Assert.False(labelsItem.GetProperty("isPaused").GetBoolean());
        Assert.False(labelsItem.GetProperty("requiresSession").GetBoolean());

        var sessionItem = McpDiagnostics.ObjectInArray(initial.GetProperty("items"), "name", "session-labels");
        Assert.True(sessionItem.GetProperty("requiresSession").GetBoolean());
        Assert.False(sessionItem.GetProperty("isPaused").GetBoolean());

        var pausedItem = McpDiagnostics.ObjectInArray(initial.GetProperty("items"), "name", "paused-labels");
        Assert.True(pausedItem.GetProperty("isPaused").GetBoolean());
        Assert.Equal("ReceiveDisabled", pausedItem.GetProperty("status").GetString());

        var subItem = McpDiagnostics.ObjectInArray(initial.GetProperty("items"), "name", "warehouse");
        Assert.Equal("Subscription", subItem.GetProperty("kind").GetString());
        Assert.Equal("dispatch", subItem.GetProperty("topic").GetString());

        // Filter out paused & session entities.
        var filteredCall = await host.CallToolAsync("list_waiting_entities", new Dictionary<string, object?>
        {
            ["includePaused"] = false,
            ["includeSessionEntities"] = false
        }).WaitAsync(Timeout);
        var filtered = McpDiagnostics.AssertSuccess(filteredCall);
        Assert.Equal(2, filtered.GetProperty("totalWaiting").GetInt32());
        Assert.Equal(["labels", "warehouse"],
            filtered.GetProperty("items").EnumerateArray()
                .Select(i => i.GetProperty("name").GetString()!)
                .Order(StringComparer.Ordinal));

        // 2. Attach receiver with 0 credit on labels, and a session receiver with 0 credit on session-labels.
        //    Verify MCP views update WITHOUT receiving any messages.
        var factory = new AmqpConnectionFactory();
        var connection = await factory.OpenConnectionAsync(
            new Uri($"amqp://127.0.0.1:{port}"),
            new SaslAnonymousHandler("ANONYMOUS"),
            TimeSpan.FromSeconds(5));
        try
        {
            var amqpSession = connection.CreateSession(new AmqpSessionSettings());
            await amqpSession.OpenAsync(TimeSpan.FromSeconds(5));

            var labelsReceiver = new ReceivingAmqpLink(amqpSession, ReceiverSettings("labels", credit: 0));
            await labelsReceiver.OpenAsync(TimeSpan.FromSeconds(5));
            var sessionReceiver = new ReceivingAmqpLink(amqpSession, SessionReceiverSettings("session-labels", "printer-1", credit: 0));
            await sessionReceiver.OpenAsync(TimeSpan.FromSeconds(5));

            var labelsCounts = await PollMcpCountsAsync(host, "Queue", "labels",
                c => c.GetProperty("attachedReceivers").GetInt32() == 1);
            Assert.Equal(1, labelsCounts.GetProperty("active").GetInt32());
            Assert.Equal(0, labelsCounts.GetProperty("locked").GetInt32());
            Assert.Equal(1, labelsCounts.GetProperty("attachedReceivers").GetInt32());
            Assert.Equal(0, labelsCounts.GetProperty("sessionReceivers").GetInt32());
            Assert.Equal(0L, labelsCounts.GetProperty("availableCredit").GetInt64());

            var sessionCounts = await PollMcpCountsAsync(host, "Queue", "session-labels",
                c => c.GetProperty("attachedReceivers").GetInt32() == 1);
            Assert.Equal(1, sessionCounts.GetProperty("active").GetInt32());
            Assert.Equal(1, sessionCounts.GetProperty("attachedReceivers").GetInt32());
            Assert.Equal(1, sessionCounts.GetProperty("sessionReceivers").GetInt32());
            Assert.Equal(0L, sessionCounts.GetProperty("availableCredit").GetInt64());
            Assert.True(sessionCounts.GetProperty("requiresSession").GetBoolean());

            // Neither labels nor session-labels appear in list_waiting_entities while attached.
            var whileAttached = McpDiagnostics.AssertSuccess(
                await host.CallToolAsync("list_waiting_entities", new Dictionary<string, object?>()).WaitAsync(Timeout));
            Assert.Equal(2, whileAttached.GetProperty("totalWaiting").GetInt32());
            Assert.Equal(["paused-labels", "warehouse"],
                whileAttached.GetProperty("items").EnumerateArray()
                    .Select(i => i.GetProperty("name").GetString()!)
                    .Order(StringComparer.Ordinal));

            // 3. Test credit grant -> loss of credit -> detach -> reconnect on empty idle-labels without receiving.
            var idleReceiver = new ReceivingAmqpLink(amqpSession, ReceiverSettings("idle-labels", credit: 0));
            await idleReceiver.OpenAsync(TimeSpan.FromSeconds(5));
            var idleAttached = await PollMcpCountsAsync(host, "Queue", "idle-labels",
                c => c.GetProperty("attachedReceivers").GetInt32() == 1);
            Assert.Equal(0L, idleAttached.GetProperty("availableCredit").GetInt64());

            idleReceiver.IssueCredit(4, drain: false, AmqpConstants.NullBinary);
            var idleCredit = await PollMcpCountsAsync(host, "Queue", "idle-labels",
                c => c.GetProperty("availableCredit").GetInt64() == 4);
            Assert.Equal(1, idleCredit.GetProperty("attachedReceivers").GetInt32());

            idleReceiver.IssueCredit(0, drain: true, AmqpConstants.NullBinary);
            var idleDrained = await PollMcpCountsAsync(host, "Queue", "idle-labels",
                c => c.GetProperty("availableCredit").GetInt64() == 0);
            Assert.Equal(1, idleDrained.GetProperty("attachedReceivers").GetInt32());

            await idleReceiver.CloseAsync(TimeSpan.FromSeconds(5));
            var idleDetached = await PollMcpCountsAsync(host, "Queue", "idle-labels",
                c => c.GetProperty("attachedReceivers").GetInt32() == 0);
            Assert.Equal(0L, idleDetached.GetProperty("availableCredit").GetInt64());

            var idleReconnected = new ReceivingAmqpLink(amqpSession, ReceiverSettings("idle-labels", credit: 2));
            await idleReconnected.OpenAsync(TimeSpan.FromSeconds(5));
            var idleBack = await PollMcpCountsAsync(host, "Queue", "idle-labels",
                c => c.GetProperty("attachedReceivers").GetInt32() == 1 && c.GetProperty("availableCredit").GetInt64() == 2);
            Assert.Equal(0, idleBack.GetProperty("active").GetInt32());

            await idleReconnected.CloseAsync(TimeSpan.FromSeconds(5));
            await labelsReceiver.CloseAsync(TimeSpan.FromSeconds(5));
            await sessionReceiver.CloseAsync(TimeSpan.FromSeconds(5));

            // After detach, labels and session-labels reappear in list_waiting_entities with active messages untouched.
            var afterDetach = await PollMcpCountsAsync(host, "Queue", "labels",
                c => c.GetProperty("attachedReceivers").GetInt32() == 0);
            Assert.Equal(1, afterDetach.GetProperty("active").GetInt32());

            var finalWaiting = McpDiagnostics.AssertSuccess(
                await host.CallToolAsync("list_waiting_entities", new Dictionary<string, object?>()).WaitAsync(Timeout));
            Assert.Equal(4, finalWaiting.GetProperty("totalWaiting").GetInt32());

            // Privacy & neutral language checks.
            var raw = finalWaiting.GetRawText() + labelsCounts.GetRawText();
            Assert.DoesNotContain("127.0.0.1", raw, StringComparison.Ordinal);
            Assert.DoesNotContain("SharedAccessKey", raw, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("unhealthy", raw, StringComparison.OrdinalIgnoreCase);
        }
        finally
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(5));
        }

        // Invalid MCP inputs fail with safe errors.
        var badKind = await host.CallToolAsync("list_waiting_entities",
            new Dictionary<string, object?> { ["kind"] = "Topic" }).WaitAsync(Timeout);
        McpDiagnostics.AssertSafeError(badKind);
    }

    [Fact]
    public async Task List_waiting_entities_bounds_large_responses_under_32_kib_and_leaves_broker_unchanged()
    {
        const string defaultQueueXml = """<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"/>""";
        using var store = new QueueMetadataStore();
        for (int i = 0; i < 60; i++)
        {
            var name = $"waiting-queue-{i:D2}-" + new string('x', 180);
            Assert.True(store.TryAdd(new QueueMetadata(name, defaultQueueXml)));
        }

        using var amqp = new AmqpHost(FreePort(), store);
        amqp.Start();
        var reader = amqp.CreateManagementReader(configFile: false);
        var sender = (IMessageSender)reader;
        var queues = (await reader.ListEntitiesAsync(new(EntityKind.Queue, Limit: 100), default)).Items;
        foreach (var q in queues)
        {
            await sender.SendAsync(new(q.Id, "payload"u8.ToArray()), default);
        }

        var instance = "sbl-bnd-" + Guid.NewGuid().ToString("N")[..12];
        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = instance,
            Reader = reader
        });
        await using var host = await McpHost.StartAsync(instance);

        var result = await host.CallToolAsync("list_waiting_entities",
            new Dictionary<string, object?> { ["limit"] = 50 }).WaitAsync(Timeout);
        Assert.InRange(McpDiagnostics.SerializedLength(result), 1, 32 * 1024);
        var json = McpDiagnostics.AssertSuccess(result);
        Assert.Equal(60, json.GetProperty("totalWaiting").GetInt32());
        Assert.True(json.GetProperty("truncated").GetBoolean());
        Assert.InRange(json.GetProperty("items").GetArrayLength(), 1, 50);

        // Verify all 60 queues still have their 1 active message untouched.
        foreach (var q in queues)
        {
            var counts = await reader.GetCountsAsync(q.Id, default);
            Assert.Equal(1, counts.Active);
            Assert.Equal(0, counts.Locked);
        }
    }

    private static async Task<JsonElement> PollMcpCountsAsync(
        McpHost host,
        string kind,
        string name,
        Func<JsonElement, bool> predicate)
    {
        var deadline = DateTime.UtcNow.AddSeconds(5);
        JsonElement last;
        while (true)
        {
            var call = await host.CallToolAsync("get_message_counts", ToolArguments.Target(kind, name))
                .WaitAsync(Timeout);
            last = McpDiagnostics.AssertSuccess(call);
            if (predicate(last) || DateTime.UtcNow >= deadline)
            {
                return last;
            }

            await Task.Delay(30);
        }
    }

    private static AmqpLinkSettings ReceiverSettings(string address, uint credit) => new()
    {
        LinkName = "r-" + Guid.NewGuid().ToString("N"),
        Role = true,
        Source = new Source { Address = address },
        Target = new Target(),
        TotalLinkCredit = credit,
        AutoSendFlow = false,
        SettleType = SettleMode.SettleOnDispose
    };

    private static AmqpLinkSettings SessionReceiverSettings(string address, string sessionId, uint credit) => new()
    {
        LinkName = "sr-" + Guid.NewGuid().ToString("N"),
        Role = true,
        Source = new Source
        {
            Address = address,
            FilterSet = new FilterSet
            {
                { new MapKey("com.microsoft:session-filter"), sessionId }
            }
        },
        Target = new Target(),
        TotalLinkCredit = credit,
        AutoSendFlow = false,
        SettleType = SettleMode.SettleOnDispose
    };

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private sealed class McpClock(DateTimeOffset now) : TimeProvider
    {
        private long _ticks = now.UtcTicks;
        public override DateTimeOffset GetUtcNow() => new(Interlocked.Read(ref _ticks), TimeSpan.Zero);
        public void Advance(TimeSpan delta) => Interlocked.Add(ref _ticks, delta.Ticks);
    }
}
