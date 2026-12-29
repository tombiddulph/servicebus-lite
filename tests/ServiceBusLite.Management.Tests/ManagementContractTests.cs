using System.Text.Json;
using ServiceBusLite.Fixtures;
using Xunit;
using static ServiceBusLite.Fixtures.ManagementExamples;

namespace ServiceBusLite.Management.Tests;

public sealed class ManagementContractTests
{
    [Fact]
    public void Sequence_numbers_are_lossless_in_both_directions()
    {
        const long sequence = 9_007_199_254_740_993;
        var summary = Example(Orders, sequence).Summary;
        var page = new MessagePage([summary], long.MaxValue);
        var json = JsonSerializer.SerializeToElement(page, JsonSerializerOptions.Web);
        Assert.Equal("9007199254740993", json.GetProperty("items")[0].GetProperty("key").GetProperty("sequenceNumber").GetString());
        Assert.Equal("9223372036854775807", json.GetProperty("nextSequence").GetString());
        Assert.False(json.GetProperty("items")[0].TryGetProperty("propertyValues", out _));
        Assert.Equal(summary, Assert.Single(json.Deserialize<MessagePage>(JsonSerializerOptions.Web)!.Items));
        var query = new MessageQuery(Orders, FromSequence: sequence);
        var request = JsonSerializer.SerializeToElement(query, JsonSerializerOptions.Web);
        Assert.Equal("9007199254740993", request.GetProperty("fromSequence").GetString());
        Assert.False(request.TryGetProperty("propertyNames", out _));
        Assert.Equal(query, request.Deserialize<MessageQuery>(JsonSerializerOptions.Web));
    }

    [Fact]
    public void Send_request_round_trips_optional_session_ids_in_json()
    {
        var request = new SendRequest(Orders, "hello"u8.ToArray(), SessionId: "order-42",
            ReplyToSessionId: "reply-7");
        var json = JsonSerializer.SerializeToElement(request, JsonSerializerOptions.Web);
        Assert.Equal("order-42", json.GetProperty("sessionId").GetString());
        Assert.Equal("reply-7", json.GetProperty("replyToSessionId").GetString());
        var roundTripped = json.Deserialize<SendRequest>(JsonSerializerOptions.Web)!;
        Assert.Equal("order-42", roundTripped.SessionId);
        Assert.Equal("reply-7", roundTripped.ReplyToSessionId);
    }

    [Fact]
    public void Detail_preserves_binary_null_and_typed_property_values()
    {
        var message = Example(Orders, 1) with
        {
            Body = new byte[] { 0, 255 },
            ApplicationProperties = new Dictionary<string, PropertyValue>
            {
                ["n"] = new("long", "9007199254740993"),
                ["empty"] = new("null", null)
            }
        };
        var json = JsonSerializer.SerializeToElement(message, JsonSerializerOptions.Web);
        Assert.Equal("AP8=", json.GetProperty("body").GetString());
        var detail = json.Deserialize<MessageDetail>(JsonSerializerOptions.Web)!;
        Assert.Equal(message.Body.ToArray(), detail.Body.ToArray());
        Assert.Equal(new PropertyValue("long", "9007199254740993"), detail.ApplicationProperties["n"]);
        Assert.Null(detail.ApplicationProperties["empty"].Value);
        Assert.False(detail.ApplicationProperties.ContainsKey("absent"));
        Assert.Equal(TimeSpan.Zero, detail.Summary.EnqueuedAt.Offset);
    }

    [Fact]
    public void Dead_letter_source_round_trips_through_annotations_for_string_values_only()
    {
        var forwarded = Example(Orders, 1) with
        {
            Annotations = new Dictionary<string, PropertyValue>
            {
                ["x-opt-deadletter-source"] = new("string", "orders/Subscriptions/workers")
            }
        };
        var json = JsonSerializer.SerializeToElement(forwarded, JsonSerializerOptions.Web);
        var roundTripped = json.Deserialize<MessageDetail>(JsonSerializerOptions.Web)!;
        Assert.Equal("orders/Subscriptions/workers", roundTripped.DeadLetterSource);

        var nonString = Example(Orders, 2) with
        {
            Annotations = new Dictionary<string, PropertyValue>
            {
                ["x-opt-deadletter-source"] = new("int", "42")
            }
        };
        Assert.Null(nonString.DeadLetterSource);
        Assert.Null(Example(Orders, 3).DeadLetterSource);
    }

    [Fact]
    public async Task A_missing_row_cannot_select_a_later_or_dead_letter_delivery()
    {
        var reader = new ManagementExamples();
        var first = await reader.ListMessagesAsync(new(Orders, Limit: 1), default);
        var key = Assert.Single(first.Items).Key;
        Assert.NotNull(first.NextSequence);
        Assert.Equal(45, first.NextSequence);
        reader.Messages.RemoveAll(m => m.Summary.Key == key);
        var error = await Assert.ThrowsAsync<ManagementException>(() => reader.GetMessageAsync(key, default));
        Assert.Equal(ManagementError.NotFound, error.Error);
        var dlq = await reader.GetMessageAsync(key with { Subqueue = Subqueue.DeadLetter }, default);
        Assert.Equal("MessageTimeToLiveExpired", dlq.Summary.DeadLetterReason);
        var next = await reader.ListMessagesAsync(new(Orders, FromSequence: first.NextSequence.Value), default);
        Assert.Equal(45, Assert.Single(next.Items).Key.SequenceNumber);
        Assert.Null(next.NextSequence);
    }

    [Fact]
    public async Task Recreating_a_queue_invalidates_old_selections()
    {
        var reader = new ManagementExamples();
        var key = reader.Messages[0].Summary.Key;
        var replacement = Orders with { InstanceId = Guid.NewGuid() };
        reader.Entities[0] = reader.Entities[0] with { Id = replacement };
        reader.Messages[0] = Example(replacement, key.SequenceNumber);
        var error = await Assert.ThrowsAsync<ManagementException>(() => reader.GetMessageAsync(key, default));
        Assert.Equal(ManagementError.StaleTarget, error.Error);
    }

    [Fact]
    public async Task Configured_subscriptions_are_read_only_with_distinct_routed_copies()
    {
        var reader = new ManagementExamples();
        var query = new EntityQuery(EntityKind.Subscription, Events, Limit: 1);
        var first = await reader.ListEntitiesAsync(query, default);
        var second = await reader.ListEntitiesAsync(query with { Continuation = first.Continuation }, default);
        Assert.Equal(All, Assert.Single(first.Items).Id);
        var west = Assert.Single(second.Items);
        Assert.Equal(West, west.Id);
        Assert.True(west.ConfigurationOwned);
        Assert.False(west.CanEdit);
        var original = await reader.GetMessageAsync(new(All, Subqueue.Main, 1), default);
        var routed = await reader.GetMessageAsync(new(West, Subqueue.Main, 1), default);
        Assert.False(original.ApplicationProperties.ContainsKey("routed"));
        Assert.Equal("yes", routed.ApplicationProperties["routed"].Value);
    }

    [Fact]
    public async Task Empty_unready_disconnected_and_busy_are_distinct()
    {
        var reader = new ManagementExamples();
        Assert.True((await reader.GetBrokerAsync(default)).Ready);
        reader.Messages.Clear();
        Assert.Empty((await reader.ListMessagesAsync(new(Orders), default)).Items);
        Assert.Equal(0, (await reader.GetCountsAsync(Orders, default)).Active);
        reader.Ready = false;
        Assert.False((await reader.GetBrokerAsync(default)).Ready);
        foreach (var failure in new[] { ManagementError.Unavailable, ManagementError.Busy })
        {
            reader.Failure = failure;
            var status = await Assert.ThrowsAsync<ManagementException>(() => reader.GetBrokerAsync(default));
            Assert.Equal(failure, status.Error);
            var error = await Assert.ThrowsAsync<ManagementException>(() => reader.GetCountsAsync(Orders, default));
            Assert.Equal(failure, error.Error);
        }
        await Assert.ThrowsAsync<OperationCanceledException>(() => reader.GetCountsAsync(Orders, new CancellationToken(true)));
    }
}
