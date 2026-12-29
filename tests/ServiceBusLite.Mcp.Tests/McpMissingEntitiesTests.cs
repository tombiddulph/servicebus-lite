using System.Text.Json;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Management;
using Xunit;

namespace ServiceBusLite.Mcp.Tests;

public sealed class McpMissingEntitiesTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(25);

    [Fact]
    public async Task Pages_long_targets_in_broker_order_with_and_without_resolved_entries()
    {
        await using var fixture = await DiagnosticFixture.StartAsync(sqlite: false, seedBilling: false);
        await using var host = await McpHost.StartWithControlledStdinAsync(fixture.Instance);
        var names = Enumerable
            .Range(0, 60)
            .Select(i => $"missing-{i:D2}-{new string('x', 230)}")
            .ToArray();
        foreach (var name in names)
        {
            Assert.False((await fixture.Administration.QueueExistsAsync(name)).Value);
        }
        await fixture.Administration.CreateQueueAsync(names[0]);
        var snapshot = Assert
            .IsAssignableFrom<IActivityReader>(fixture.Reader)
            .GetMissingEntities();
        Assert.Equal(60, snapshot.Items.Count);

        foreach (var includeResolved in new[] { true, false })
        {
            var expected = snapshot
                .Items.Where(item => includeResolved || !item.Resolved)
                .Select(item => item.Target)
                .ToArray();
            var seen = new List<string>();
            string? cursor = null;
            do
            {
                var limit = cursor is null ? 50 : 13;
                var result = await host.CallToolAsync(
                        "get_missing_entities",
                        new Dictionary<string, object?>
                        {
                            ["includeResolved"] = includeResolved,
                            ["limit"] = limit,
                            ["cursor"] = cursor,
                        }
                    )
                    .WaitAsync(Timeout);
                McpDiagnostics.AssertNoPrivateData(result, fixture);
                Assert.True(McpDiagnostics.SerializedLength(result) <= 32 * 1024);
                var page = McpDiagnostics.AssertSuccess(result);
                Assert.Equal(expected.Length, page.GetProperty("totalCount").GetInt32());
                Assert.Equal(59, page.GetProperty("unresolvedCount").GetInt32());
                Assert.False(page.GetProperty("historyTruncated").GetBoolean());
                var items = McpDiagnostics.Items(page);
                Assert.InRange(items.GetArrayLength(), 1, limit);
                if (cursor is null)
                {
                    Assert.True(items.GetArrayLength() < 50); // Byte budget, not the requested limit.
                }
                seen.AddRange(
                    items.EnumerateArray().Select(item => item.GetProperty("target").GetString()!)
                );
                cursor = page.GetProperty("nextCursor").GetString();
                Assert.Equal(seen.Count < expected.Length, cursor is not null);
                Assert.Equal(cursor is not null, page.GetProperty("isTruncated").GetBoolean());
            } while (cursor is not null);
            Assert.Equal(expected, seen);
        }
    }

    [Fact]
    public async Task Rejects_wrong_filter_changed_snapshot_eviction_and_reconnect()
    {
        await using var fixture = await DiagnosticFixture.StartAsync(sqlite: false, seedBilling: false);
        await using var host = await McpHost.StartWithControlledStdinAsync(fixture.Instance);
        var capacity = Assert
            .IsAssignableFrom<IActivityReader>(fixture.Reader)
            .GetMissingEntities()
            .Capacity;
        for (var i = 0; i < capacity; i++)
        {
            Assert.False((await fixture.Administration.QueueExistsAsync($"missing-{i}")).Value);
        }

        async Task<JsonElement> Page(string? cursor = null) =>
            McpDiagnostics.AssertSuccess(
                await host.CallToolAsync(
                        "get_missing_entities",
                        new Dictionary<string, object?> { ["cursor"] = cursor }
                    )
                    .WaitAsync(Timeout)
            );

        async Task AssertStale(string cursor, bool includeResolved = true)
        {
            var result = await host.CallToolAsync(
                    "get_missing_entities",
                    new Dictionary<string, object?>
                    {
                        ["cursor"] = cursor,
                        ["includeResolved"] = includeResolved,
                    }
                )
                .WaitAsync(Timeout);
            Assert.Contains("stale_cursor", McpDiagnostics.AssertSafeError(result, cursor));
        }

        var first = McpDiagnostics.NextCursor(await Page())!;
        await AssertStale(first, includeResolved: false);
        await AssertStale("unknown-cursor");
        var invalid = await host.CallToolAsync(
                "get_missing_entities",
                new Dictionary<string, object?> { ["limit"] = 51 }
            )
            .WaitAsync(Timeout);
        Assert.Contains("invalid_input", McpDiagnostics.AssertSafeError(invalid));

        Assert.False(
            (await fixture.Administration.QueueExistsAsync($"missing-{capacity - 1}")).Value
        );
        await AssertStale(first);
        var updated = McpDiagnostics.NextCursor(await Page())!;
        await fixture.Administration.CreateQueueAsync("missing-0");
        await AssertStale(updated);
        var resolved = McpDiagnostics.NextCursor(await Page())!;
        Assert.False((await fixture.Administration.QueueExistsAsync("overflow")).Value);
        await AssertStale(resolved);

        var page = await Page();
        var count = McpDiagnostics.Items(page).GetArrayLength();
        while (McpDiagnostics.NextCursor(page) is { } cursor)
        {
            Assert.True(count < capacity);
            page = await Page(cursor);
            Assert.NotEmpty(McpDiagnostics.Items(page).EnumerateArray());
            count += McpDiagnostics.Items(page).GetArrayLength();
        }
        Assert.Equal(capacity, count);
        Assert.True(page.GetProperty("historyTruncated").GetBoolean());
        Assert.True(page.GetProperty("isTruncated").GetBoolean());
        Assert.Equal(JsonValueKind.Null, page.GetProperty("nextCursor").ValueKind);

        var reader = Assert.IsAssignableFrom<IActivityReader>(fixture.Reader);
        var snapshot = JsonSerializer.Serialize(reader.GetMissingEntities());
        var beforeReconnect = McpDiagnostics.NextCursor(await Page())!;
        await fixture.RestartManagementAsync();
        var beforeRestart = McpDiagnostics.NextCursor(await Page())!;
        Assert.Equal(snapshot, JsonSerializer.Serialize(reader.GetMissingEntities()));
        await AssertStale(beforeReconnect);

        await fixture.RestartAsync();
        Assert.Empty(McpDiagnostics.Items(await Page()).EnumerateArray());
        await AssertStale(beforeRestart);
    }

    [Fact]
    public async Task Get_missing_entities_reports_admin_lookups_subscription_attach_and_resolution_read_only()
    {
        await using var fixture = await DiagnosticFixture.StartAsync(sqlite: false, seedBilling: false, fullCapabilities: true);
        await using var host = await McpHost.StartWithControlledStdinAsync(fixture.Instance);

        // Initially empty.
        var initialResult = await host.CallToolAsync("get_missing_entities").WaitAsync(Timeout);
        var initial = McpDiagnostics.AssertSuccess(initialResult);
        Assert.Empty(McpDiagnostics.Items(initial).EnumerateArray());
        Assert.Equal(0, initial.GetProperty("unresolvedCount").GetInt32());
        Assert.False(initial.GetProperty("isTruncated").GetBoolean());

        // Two lookups of a missing queue.
        Assert.False((await fixture.Administration.QueueExistsAsync("sorting-west")).Value);
        Assert.False((await fixture.Administration.QueueExistsAsync("sorting-west")).Value);

        // Failed subscription attach via AMQP against a non-existent topic/subscription.
        await using (var receiver = fixture.Client.CreateReceiver("parcels", "missing-west"))
        {
            var ex = await Assert.ThrowsAsync<ServiceBusException>(() =>
                receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(ServiceBusFailureReason.MessagingEntityNotFound, ex.Reason);
        }

        // Verify grouped missing entities via MCP.
        var missingResult = await host.CallToolAsync("get_missing_entities").WaitAsync(Timeout);
        McpDiagnostics.AssertNoPrivateData(missingResult, fixture);
        var missing = McpDiagnostics.AssertSuccess(missingResult);
        Assert.Equal(2, missing.GetProperty("unresolvedCount").GetInt32());
        var items = McpDiagnostics.Items(missing).EnumerateArray().ToArray();
        Assert.Equal(2, items.Length);

        var queueLookup = Assert.Single(items, item => item.GetProperty("target").GetString() == "sorting-west");
        Assert.Equal("AdminLookup", queueLookup.GetProperty("operation").GetString());
        Assert.Equal(2, queueLookup.GetProperty("count").GetInt64());
        Assert.False(queueLookup.GetProperty("resolved").GetBoolean());
        Assert.Equal(JsonValueKind.Null, queueLookup.GetProperty("resolvedAtUtc").ValueKind);

        var subAttach = Assert.Single(items, item => item.GetProperty("target").GetString() == "parcels/Subscriptions/missing-west");
        Assert.Equal("Subscription", subAttach.GetProperty("entityType").GetString());
        Assert.Equal(1, subAttach.GetProperty("count").GetInt64());
        Assert.False(subAttach.GetProperty("resolved").GetBoolean());

        // Missing entities must never be auto-created.
        var listQueues = McpDiagnostics.AssertSuccess(
            await host.CallToolAsync("list_entities", ToolArguments.ListEntities("Queue")).WaitAsync(Timeout));
        Assert.DoesNotContain(McpDiagnostics.Items(listQueues).EnumerateArray(),
            item => McpDiagnostics.EntityKey(item).Name == "sorting-west");

        // Bound check: limit=1 returns 1 item and marks truncated.
        var limited = McpDiagnostics.AssertSuccess(await host.CallToolAsync("get_missing_entities",
            new Dictionary<string, object?> { ["limit"] = 1 }).WaitAsync(Timeout));
        Assert.Single(McpDiagnostics.Items(limited).EnumerateArray());
        Assert.True(limited.GetProperty("isTruncated").GetBoolean());

        // Invalid limit fails safely.
        var badLimit = await host.CallToolAsync("get_missing_entities",
            new Dictionary<string, object?> { ["limit"] = 0 }).WaitAsync(Timeout);
        McpDiagnostics.AssertSafeError(badLimit, McpDiagnostics.PrivateSecrets(fixture));

        // Create both missing entities; entries must now be marked resolved.
        await fixture.Administration.CreateQueueAsync("sorting-west");
        await fixture.Administration.CreateTopicAsync("parcels");
        await fixture.Administration.CreateSubscriptionAsync("parcels", "missing-west");

        var afterCreate = McpDiagnostics.AssertSuccess(
            await host.CallToolAsync("get_missing_entities").WaitAsync(Timeout));
        Assert.Equal(0, afterCreate.GetProperty("unresolvedCount").GetInt32());
        var resolvedItems = McpDiagnostics.Items(afterCreate).EnumerateArray().ToArray();
        Assert.Equal(2, resolvedItems.Length);
        Assert.All(resolvedItems, item =>
        {
            Assert.True(item.GetProperty("resolved").GetBoolean());
            Assert.Equal(JsonValueKind.String, item.GetProperty("resolvedAtUtc").ValueKind);
        });

        // includeResolved=false filters out resolved entries.
        var unresolvedOnly = McpDiagnostics.AssertSuccess(await host.CallToolAsync("get_missing_entities",
            new Dictionary<string, object?> { ["includeResolved"] = false }).WaitAsync(Timeout));
        Assert.Empty(McpDiagnostics.Items(unresolvedOnly).EnumerateArray());
        Assert.Equal(0, unresolvedOnly.GetProperty("unresolvedCount").GetInt32());

        McpDiagnostics.AssertCleanLogs(host, fixture);
    }
}
