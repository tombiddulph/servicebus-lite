using System.Text.Json;
using ServiceBusLite.Broker.Diagnostics;
using Xunit;
using static ServiceBusLite.Broker.Diagnostics.DiagnosticEventKind;

namespace ServiceBusLite.Tests.Diagnostics;

public sealed class DiagnosticHistoryTests
{
    private static readonly DateTimeOffset Start = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

    [Fact]
    public void SampleTimelineDistinguishesPublishesCopiesAndRetries()
    {
        var history = new DiagnosticHistory(timeProvider: new FakeTimeProvider(Start));
        var publish = new DiagnosticMessage("order-98", "checkout");
        var west = publish.CreateCopy();
        const string path = "events/Subscriptions/west";
        history.Record(Published, publish, "events");
        history.Record(Copied, publish.CreateCopy(), "events/Subscriptions/all", 1);
        history.Record(Copied, west, path, 7, ruleName: "west");
        history.Record(Delivered, west, path, 7, deliveryAttempt: 1);
        history.Record(Abandoned, west, path, 7, deliveryAttempt: 1);
        history.Record(Delivered, west, path, 7, deliveryAttempt: 2);
        history.Record(Completed, west, path, 7, deliveryAttempt: 2);
        history.Record(Published, new DiagnosticMessage("order-98", "checkout"), "events");

        var page = history.ReadAfter();
        Assert.Null(page.Gap);
        Assert.False(page.BrokerChanged);
        Assert.All(page.Events, e =>
        {
            Assert.Equal(history.BrokerInstanceId, e.Cursor.BrokerInstanceId);
            Assert.Equal(Start, e.TimestampUtc);
            Assert.Equal("order-98", e.Message.MessageId);
            Assert.Equal("checkout", e.Message.CorrelationId);
        });
        Assert.Equal(4, page.Events.Select(e => e.Message.InstanceId).Distinct().Count());
        Assert.Equal(publish.InstanceId, page.Events[1].Message.ParentInstanceId);
        Assert.Equal(publish.InstanceId, page.Events[2].Message.ParentInstanceId);
        Assert.Equal("west", page.Events[2].RuleName);
        Assert.Equal([null, 1, 1, 2, 2],
            page.Events.Where(e => e.Message.InstanceId == west.InstanceId).Select(e => e.DeliveryAttempt));
    }

    [Fact]
    public void DefaultsBoundCountAndAgeAndNeverCaptureBodies()
    {
        var clock = new FakeTimeProvider(Start);
        var history = new DiagnosticHistory(timeProvider: clock);
        var message = new DiagnosticMessage();
        for (int i = 0; i <= 10_000; i++)
        {
            history.Record(Published, message, "orders", body: [1]);
        }

        clock.Advance(TimeSpan.FromMinutes(30) - TimeSpan.FromTicks(1));
        var page = history.ReadAfter(limit: 1);
        var item = Assert.Single(page.Events);
        Assert.Equal(new DiagnosticGap(1, 1), page.Gap);
        Assert.Equal(2, item.Cursor.Position);
        Assert.Null(item.CapturedBodyBytes);
        Assert.Null(history.ReadBody(item.Cursor));

        clock.Advance(TimeSpan.FromTicks(1));
        var expired = history.ReadAfter(page.Next);
        Assert.Empty(expired.Events);
        Assert.Equal(new DiagnosticGap(3, 10_001), expired.Gap);
        Assert.Equal(10_001, expired.Next.Position);
        Assert.Null(history.ReadAfter(expired.Next).Gap);
    }

    [Fact]
    public void BodyBudgetEvictsOldestEventsAndOmitsOversizedBodiesWithoutDroppingMetadata()
    {
        var clock = new FakeTimeProvider(Start);
        var history = new DiagnosticHistory(bodyByteBudget: 4, retention: TimeSpan.FromSeconds(1), timeProvider: clock);
        var message = new DiagnosticMessage();
        history.Record(Published, message, "orders", body: [1, 2]);
        history.Record(Delivered, message, "orders", body: [3, 4]);
        var first = history.ReadAfter();
        Assert.Equal(4, first.Events.Sum(e => e.CapturedBodyBytes));

        clock.Advance(TimeSpan.FromMilliseconds(500));
        history.Record(Abandoned, message, "orders", body: [1, 2, 3, 4, 5]);
        Assert.Null(history.ReadAfter().Gap);
        history.Record(Delivered, message, "orders", body: [5, 6, 7]);
        var page = history.ReadAfter();
        Assert.Equal(new DiagnosticGap(1, 2), page.Gap);
        Assert.Equal([null, 3], page.Events.Select(e => e.CapturedBodyBytes));
        Assert.Null(history.ReadBody(first.Next));
        Assert.Null(history.ReadBody(page.Events[0].Cursor));
        Assert.Equal(new byte[] { 5, 6, 7 }, history.ReadBody(page.Next));

        clock.Advance(TimeSpan.FromSeconds(1));
        Assert.Null(history.ReadBody(page.Next));
        Assert.Empty(history.ReadAfter().Events);
    }

    [Fact]
    public void BodyIsCopiedInAndOutAndExcludedFromPageSerializationAndFormatting()
    {
        var history = new DiagnosticHistory(bodyByteBudget: 64);
        byte[] body = "private payload"u8.ToArray();
        history.Record(Published, new DiagnosticMessage("private id"), "private path", body: body);
        var page = history.ReadAfter();
        var item = Assert.Single(page.Events);
        var json = JsonSerializer.Serialize(page);
        Assert.DoesNotContain(Convert.ToBase64String(body), json);
        Assert.DoesNotContain("private payload", json);
        Assert.DoesNotContain("private", item.ToString());
        Assert.DoesNotContain("private", item.Message.ToString());

        body[0] = 0;
        history.ReadBody(item.Cursor)![1] = 0;
        Assert.Equal("private payload"u8.ToArray(), history.ReadBody(item.Cursor));
    }

    [Fact]
    public void OversizedMetadataIsOmitted()
    {
        var history = new DiagnosticHistory();
        string huge = new('x', 10_000);
        history.Record(Copied, new DiagnosticMessage(huge, huge), huge, ruleName: huge);
        var item = Assert.Single(history.ReadAfter().Events);
        Assert.Null(item.Message.MessageId);
        Assert.Null(item.Message.CorrelationId);
        Assert.Null(item.EntityPath);
        Assert.Null(item.RuleName);
    }

    [Fact]
    public void ClearAndDisableInvalidateBodyLookupsAndPreserveGapsForAnOpenReader()
    {
        var history = new DiagnosticHistory(capacity: 2, bodyByteBudget: 2);
        var message = new DiagnosticMessage();
        history.Record(Published, message, "orders", body: [1]);
        history.Record(Delivered, message, "orders", body: [2]);
        using var reader = history.ReadAfter().Events.GetEnumerator();
        Assert.True(reader.MoveNext());
        var first = reader.Current.Cursor;
        history.Clear();
        Assert.True(reader.MoveNext());
        Assert.Null(history.ReadBody(first));
        Assert.Null(history.ReadBody(reader.Current.Cursor));
        Assert.Empty(history.ReadAfter().Events);

        history.Record(Abandoned, message, "orders", body: [3]);
        var third = history.ReadAfter(first);
        Assert.Equal(new DiagnosticGap(2, 2), third.Gap);
        Assert.Null(history.ReadBody(first));
        Assert.Equal(new byte[] { 3 }, history.ReadBody(third.Next));
        history.Enabled = false;
        Assert.False(history.CaptureBodies);
        history.CaptureBodies = true; // A stale confirmation while capture is disabled.
        Assert.False(history.CaptureBodies);
        history.Record(Delivered, message, "orders", body: [4]);
        var disabled = history.ReadAfter();
        Assert.False(disabled.Enabled);
        Assert.Empty(disabled.Events);
        Assert.Null(history.ReadBody(third.Next));

        history.Enabled = true;
        history.Record(Completed, message, "orders", body: [5]);
        var resumed = history.ReadAfter(third.Next);
        Assert.True(resumed.Enabled);
        Assert.Null(history.ReadBody(resumed.Next));
        Assert.Equal(new DiagnosticGap(4, 4), resumed.Gap);
        Assert.Equal(5, Assert.Single(resumed.Events).Cursor.Position);
    }

    [Fact]
    public void RestartResetsContinuationAndRejectsOldBodyLookupEvenAtSamePosition()
    {
        var before = new DiagnosticHistory();
        before.Record(Published, new(), "orders");
        var cursor = before.ReadAfter().Next;
        var after = new DiagnosticHistory(bodyByteBudget: 1);
        after.Record(Published, new(), "orders", body: [1]);
        var restarted = after.ReadAfter(cursor);
        Assert.True(restarted.BrokerChanged);
        Assert.Null(after.ReadBody(cursor));
        Assert.Equal(1, Assert.Single(restarted.Events).Cursor.Position);
        Assert.False(after.ReadAfter(restarted.Next).BrokerChanged);
    }

    [Fact]
    public async Task ConcurrentWritersContinuePastAStalledReaderAndResumeInPositionOrder()
    {
        var history = new DiagnosticHistory(capacity: 300, bodyByteBudget: 600);
        history.Record(Published, new(), "orders");
        using var reader = history.ReadAfter().Events.GetEnumerator();
        Assert.True(reader.MoveNext());

        await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => Task.Run(() =>
        {
            for (int i = 0; i < 500; i++)
            {
                history.Record(Published, new(), "orders", body: [1, 2]);
            }
        }))).WaitAsync(TimeSpan.FromSeconds(10));

        var page = history.ReadAfter(reader.Current.Cursor, int.MaxValue);
        Assert.Equal(new DiagnosticGap(2, 1701), page.Gap);
        Assert.Equal(256, page.Events.Count);
        var rest = history.ReadAfter(page.Next);
        Assert.Null(rest.Gap);
        var retained = page.Events.Concat(rest.Events).ToArray();
        Assert.Equal(Enumerable.Range(1702, 300).Select(i => (long)i), retained.Select(e => e.Cursor.Position));
        Assert.Equal(600, retained.Sum(e => e.CapturedBodyBytes));
        Assert.Empty(history.ReadAfter(rest.Next).Events);
    }

    [Fact]
    public void BodyConsentGatesRetentionAndWithdrawalKeepsMetadata()
    {
        var history = new DiagnosticHistory();
        var message = new DiagnosticMessage("order");
        history.Record(Published, message, "orders", body: [1, 2]);
        Assert.False(history.CaptureBodies);
        Assert.Equal(0, history.BodyByteBudget);
        var initial = history.ReadAfter();
        Assert.Null(Assert.Single(initial.Events).CapturedBodyBytes);
        Assert.Null(history.ReadBody(initial.Next));

        history.CaptureBodies = true;
        Assert.True(history.CaptureBodies);
        Assert.Equal(DiagnosticHistory.MaxBodyByteBudget, history.BodyByteBudget);
        history.Record(Published, message, "orders", body: [3, 4]);
        var captured = history.ReadAfter();
        Assert.Equal([null, 2], captured.Events.Select(e => e.CapturedBodyBytes));
        Assert.Equal(new byte[] { 3, 4 }, history.ReadBody(captured.Next));

        history.CaptureBodies = false;
        Assert.False(history.CaptureBodies);
        Assert.Null(history.ReadBody(captured.Next));
        var retained = history.ReadAfter();
        Assert.Equal(2, retained.Events.Count);
        Assert.All(retained.Events, e => Assert.Null(e.CapturedBodyBytes));

        history.CaptureBodies = true;
        Assert.Null(history.ReadBody(captured.Next));
    }

    [Fact]
    public void RejectsInvalidLimitsAndPositions()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new DiagnosticHistory(capacity: 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => new DiagnosticHistory(retention: TimeSpan.Zero));
        Assert.Throws<ArgumentOutOfRangeException>(() => new DiagnosticHistory(bodyByteBudget: -1));
        var history = new DiagnosticHistory();
        Assert.Throws<ArgumentOutOfRangeException>(() => history.ReadAfter(limit: 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => history.ReadAfter(new(history.BrokerInstanceId, -1)));
        Assert.Throws<ArgumentOutOfRangeException>(() => history.ReadAfter(new(history.BrokerInstanceId, 1)));
    }
}
