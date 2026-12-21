using System.Text.Json;
using ServiceBusLite.Broker.Diagnostics;
using ServiceBusLite.Management;
using Xunit;
using static ServiceBusLite.Broker.Diagnostics.DiagnosticEventKind;

namespace ServiceBusLite.Conformance;

public sealed class ActivityReaderTests
{
    [Fact]
    public void Pages_cover_retained_history_without_advancing_a_paused_view_or_reusing_a_foreign_cursor()
    {
        using var host = new AmqpHost(5672);
        var activity = Assert.IsAssignableFrom<IActivityReader>(host.CreateManagementReader());
        var history = host.History;
        var message = new DiagnosticMessage("order", "checkout");
        for (int i = 1; i <= 10_050; i++)
            history.Record(Published, message, "orders", i);

        var status = activity.GetActivityStatus();
        Assert.Equal(50, status.MissingThrough);
        var query = new ActivityQuery(status.BrokerInstanceId, status.Latest);
        history.Record(Completed, message, "orders", 1);
        var first = activity.ReadActivity(query);
        Assert.Equal(100, first.Events.Count);
        Assert.Equal(10_050, first.Events[0].Position);
        var second = activity.ReadActivity(query with { Through = first.NextThrough!.Value });
        Assert.Equal(first.Events[^1].Position - 1, second.Events[0].Position);
        Assert.Empty(activity.ReadActivity(query with { Through = 51 }).Events);
        Assert.Equal(10_051, activity.GetActivityStatus().Latest);
        Assert.Equal(ManagementError.StaleTarget, Assert.Throws<ManagementException>(() =>
            activity.ReadActivity(query with { BrokerInstanceId = Guid.NewGuid() })).Error);
        Assert.Equal(ManagementError.InvalidRequest, Assert.Throws<ManagementException>(() =>
            activity.ReadActivity(query with { Id = new string('x', 129) })).Error);
        Assert.Equal(ManagementError.InvalidRequest, Assert.Throws<ManagementException>(() =>
            activity.ReadActivity(query with { Through = 10_052 })).Error);

        var capture = (IActivityCapture)activity;
        capture.ClearHistory();
        history.Record(Published, message, "orders");
        Assert.Empty(activity.ReadActivity(query).Events);
        capture.SetCapture(false);
        history.Record(Abandoned, message, "orders");
        Assert.Equal(new ActivityStatus(history.BrokerInstanceId, 10_053, 10_053, false), activity.GetActivityStatus());
    }

    [Fact]
    public void Filters_scan_older_batches_and_follow_routed_copies_by_identity()
    {
        using var host = new AmqpHost(5672);
        var activity = Assert.IsAssignableFrom<IActivityReader>(host.CreateManagementReader());
        var history = host.History;
        var root = new DiagnosticMessage("repeat", "checkout-1");
        var copy = root.CreateCopy();
        const string path = "events/Subscriptions/west";
        history.Record(Published, root, "events");
        history.Record(Copied, copy, path, 1, ruleName: "western");
        history.Record(Delivered, copy, path, 1, 1);
        history.Record(Abandoned, copy, path, 1, 1);
        history.Record(Delivered, copy, path, 1, 2);
        history.Record(Completed, copy, path, long.MaxValue, 2);
        for (int i = 0; i < 300; i++)
            history.Record(Published, new("repeat", "checkout-1"), "events");

        var query = new ActivityQuery(history.BrokerInstanceId, activity.GetActivityStatus().Latest);
        var filtered = activity.ReadActivity(query with { Entity = "WEST", Id = "checkout", Result = "copied" });
        var row = Assert.Single(filtered.Events);
        Assert.Equal("western", row.RuleName);
        var family = activity.ReadActivity(query with { Publication = row.ParentInstanceId });
        Assert.Equal(6, family.Events.Count);
        Assert.Equal(root.InstanceId, family.Events[^1].InstanceId);
        Assert.Equal(new int?[] { 2, 2, 1, 1, null, null }, family.Events.Select(e => e.DeliveryAttempt));
        var json = JsonSerializer.SerializeToElement(family.Events[0], JsonSerializerOptions.Web);
        Assert.Equal("9223372036854775807", json.GetProperty("sequenceNumber").GetString());
    }
}
