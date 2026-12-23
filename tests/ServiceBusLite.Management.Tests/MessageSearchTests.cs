using System.Text.Json;
using ServiceBusLite.Fixtures;
using Xunit;
using static ServiceBusLite.Fixtures.ManagementExamples;

namespace ServiceBusLite.Management.Tests;

public sealed class MessageSearchTests
{
    [Fact]
    public async Task SparseSearchTraverses100kWithoutReadingBodiesOrSkippingMatches()
    {
        var reader = new SyntheticReader();
        var query = new MessageSearchQuery(Orders, Subject: "rare");
        long? next = 0;
        int scanned = 0;
        var matches = new List<long>();
        while (next is long start)
        {
            var page = await reader.SearchMessagesAsync(query, start, default);
            Assert.InRange(page.Scanned, 1, MessageSearchOperations.MaxScanned);
            Assert.True(page.NextSequence is null || page.NextSequence > start);
            scanned += page.Scanned;
            matches.AddRange(page.Items.Select(row => row.Key.SequenceNumber));
            next = page.NextSequence;
        }
        Assert.Equal(100_000, scanned);
        Assert.Equal([33_333L, 66_666L, 99_999L], matches);
        Assert.Equal(0, reader.DetailReads);

        var full = await reader.SearchMessagesAsync(new(Orders), 0, default);
        Assert.Equal(MessageSearchOperations.MaxResults, full.Items.Count);
        Assert.Equal(full.Items[^1].Key.SequenceNumber + 1, full.NextSequence);
    }

    [Fact]
    public async Task ExactFiltersMatchTogetherAndDoNotSubstituteALaterSequence()
    {
        var reader = new ManagementExamples();
        var dlq = reader.Messages[2];
        reader.Messages[2] = dlq with { Summary = dlq.Summary with { CorrelationId = "ABC" } };
        var query = new MessageSearchQuery(Orders, Subqueue.DeadLetter, 42, "order-97", "ABC", "created",
            Now.AddMinutes(-5), Now, 0, "application/json", "MessageTimeToLiveExpired",
            "region", new("string", "west"), "orderId");
        var page = await reader.SearchMessagesAsync(query, 0, default);
        Assert.Equal(reader.Messages[2].Summary, Assert.Single(page.Items));
        Assert.Null(page.NextSequence);

        foreach (var miss in new[]
        {
            query with { Sequence = 41 }, query with { MessageId = "order" }, query with { CorrelationId = "abc" },
            query with { Subject = "Created" }, query with { EnqueuedBefore = Now.AddMinutes(-5), EnqueuedFrom = null },
            query with { DeliveryCount = 1 }, query with { ContentType = "text/plain" },
            query with { DeadLetterReason = "Expired" }, query with { Property = new("symbol", "west") },
            query with { BodyContains = "order.*" }
        })
        {
            Assert.Empty((await reader.SearchMessagesAsync(miss, 0, default)).Items);
        }
    }

    [Fact]
    public async Task BodyScanBoundsDetailReadsReportsSkippedRowsAndHonorsCancellation()
    {
        using var cancel = new CancellationTokenSource();
        var reader = new SyntheticReader();
        var query = new MessageSearchQuery(Orders, BodyContains: "needle");
        var page = await reader.SearchMessagesAsync(query, 0, default);
        Assert.Equal(MessageSearchOperations.MaxDetails, reader.DetailReads);
        Assert.Equal(reader.DetailReads + 1, page.NextSequence);
        Assert.Equal(1, page.Stale);
        Assert.Equal(3, page.NonText);
        Assert.Equal(1, page.Oversized);
        Assert.Equal(6, Assert.Single(page.Items).Key.SequenceNumber);

        reader.OnDetail = cancel.Cancel;
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            reader.SearchMessagesAsync(query, page.NextSequence!.Value, cancel.Token));
        Assert.Equal(MessageSearchOperations.MaxDetails + 1, reader.DetailReads);
    }

    [Fact]
    public async Task Body_text_allows_tab_cr_and_lf_but_rejects_other_control_characters()
    {
        var reader = new ManagementExamples();
        var row = reader.Messages[0] with
        {
            Body = "line1\r\nline2\tend"u8.ToArray(),
            BodyKind = "value:string"
        };
        reader.Messages.Clear();
        reader.Messages.Add(row);

        var allowed = await reader.SearchMessagesAsync(new MessageSearchQuery(Orders, BodyContains: "line2"), 0, default);
        Assert.Equal(row.Summary, Assert.Single(allowed.Items));

        reader.Messages[0] = row with { Body = new byte[] { 0x61, 0xC2, 0x85, 0x62 } };
        var rejected = await reader.SearchMessagesAsync(new MessageSearchQuery(Orders, BodyContains: "a"), 0, default);
        Assert.Empty(rejected.Items);
        Assert.Equal(1, rejected.NonText);
    }

    [Fact]
    public async Task ExportOnlyIncludesCurrentSelectionAndPreservesTypedDataWithoutInternalKeys()
    {
        var reader = new ManagementExamples();
        var properties = new Dictionary<string, PropertyValue>
        {
            ["null"] = new("null", null),
            ["zero"] = new("int", "0"),
            ["empty"] = new("string", ""),
            ["bytes"] = new("binary", "AP8="),
            ["large"] = new("ulong", "18446744073709551615"),
            ["enabled"] = new("boolean", "false"),
            ["decimal"] = new("decimal32", "AAAAAA==")
        };
        var row = Example(Orders, 9007199254740993) with
        {
            Body = new byte[] { 0, 255 },
            DataSectionLengths = [1, 0, 1],
            ApplicationProperties = properties,
            Annotations = new Dictionary<string, PropertyValue>
            {
                ["x-opt-lock-token"] = new("string", "secret"),
                ["custom"] = new("int", "1")
            }
        };
        reader.Messages.Add(row);
        var missing = reader.Messages[0].Summary;
        reader.Messages.RemoveAt(0);
        var changed = reader.Messages[0].Summary with { DeliveryCount = 5 };
        using var stream = new MemoryStream();
        var stale = await reader.ExportSelectedAsync([missing, row.Summary, changed], stream, default);
        Assert.Equal([42L, 45L], stale);
        using var json = JsonDocument.Parse(stream.ToArray());
        var item = Assert.Single(json.RootElement.EnumerateArray());
        Assert.Equal(
        [
            "Entity", "Subqueue", "SequenceNumber", "State", "EnqueuedAt", "DeliveryCount", "EncodedSize",
            "MessageId", "CorrelationId", "Subject", "ContentType", "ExpiresAt", "LockedUntil", "ScheduledFor",
            "DeadLetterReason", "DeadLetterDescription", "SystemProperties", "ApplicationProperties", "Annotations",
            "BodyKind", "DataSectionLengths", "Body"
        ], item.EnumerateObject().Select(property => property.Name));
        Assert.Equal(["Kind", "Name", "Topic"],
            item.GetProperty("Entity").EnumerateObject().Select(property => property.Name));
        Assert.Equal("9007199254740993", item.GetProperty("SequenceNumber").GetString());
        Assert.Equal(row.Body.ToArray(), item.GetProperty("Body").GetBytesFromBase64());
        Assert.Equal(row.DataSectionLengths, item.GetProperty("DataSectionLengths").Deserialize<int[]>());
        Assert.Equal(properties, item.GetProperty("ApplicationProperties").Deserialize<Dictionary<string, PropertyValue>>());
        Assert.Equal("custom", Assert.Single(item.GetProperty("Annotations").EnumerateObject()).Name);
        Assert.DoesNotContain(Orders.InstanceId.ToString(), item.GetRawText());
        Assert.DoesNotContain("secret", item.GetRawText());
    }

    [Fact]
    public async Task ExportRejectsEmptyAndOversizedDownloads()
    {
        var reader = new ManagementExamples();
        using var stream = new MemoryStream();
        await Assert.ThrowsAsync<ManagementException>(() => reader.ExportSelectedAsync([], stream, default));
        var body = new byte[256 * 1024];
        reader.Messages.Clear();
        for (int i = 1; i <= 25; i++)
        {
            reader.Messages.Add(Example(Orders, i) with { Body = body });
        }

        var selected = reader.Messages.Select(message => message.Summary).ToArray();
        var error = await Assert.ThrowsAsync<ManagementException>(() =>
            reader.ExportSelectedAsync(selected, stream, default));
        Assert.Equal(ManagementError.InvalidRequest, error.Error);
    }

    private sealed class SyntheticReader : IManagementReader
    {
        private readonly MessageDetail template = Example(Orders, 1);
        public int DetailReads { get; private set; }
        public Action? OnDetail { get; set; }

        private MessageSummary Summary(long sequence) => template.Summary with
        {
            Key = new(Orders, Subqueue.Main, sequence),
            Subject = sequence % 33333 == 0 ? "rare" : "common"
        };

        public Task<MessagePage> ListMessagesAsync(MessageQuery query, CancellationToken cancellationToken)
        {
            Assert.InRange(query.Limit, 1, 100);
            var start = (int)Math.Max(1, query.FromSequence);
            var rows = Enumerable.Range(start, Math.Min(100001 - start, query.Limit)).Select(i => Summary(i)).ToArray();
            var next = start + rows.Length;
            return Task.FromResult(new MessagePage(rows, next > 100000 ? null : next));
        }

        public Task<MessageDetail> GetMessageAsync(MessageKey key, CancellationToken cancellationToken)
        {
            DetailReads++;
            OnDetail?.Invoke();
            var detail = template with { Summary = Summary(key.SequenceNumber) };
            return Task.FromResult(key.SequenceNumber switch
            {
                1 => throw new ManagementException(ManagementError.NotFound, "Removed"),
                2 => detail with { Body = new byte[] { 255 } },
                3 => detail with { Body = "needle"u8.ToArray(), BodyKind = "value:binary" },
                4 => detail with { Body = "\0needle"u8.ToArray() },
                5 => detail with { Body = new byte[MessageSearchOperations.MaxBodyBytes + 1] },
                6 => detail with { Body = "a needle"u8.ToArray(), BodyKind = "value:string" },
                _ => detail
            });
        }

        public Task<BrokerSummary> GetBrokerAsync(CancellationToken token) => throw new NotSupportedException();
        public Task<EntityPage> ListEntitiesAsync(EntityQuery query, CancellationToken token) => throw new NotSupportedException();
        public Task<MessageCounts> GetCountsAsync(EntityId entity, CancellationToken token) => throw new NotSupportedException();
    }
}
