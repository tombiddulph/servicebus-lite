using System.Text.Json;
using Azure.Messaging.ServiceBus;
using Xunit;

namespace ServiceBusLite.Mcp.Tests;

public sealed class McpMissingEntitiesTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(25);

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
