using System.Buffers;
using System.Text;
using System.Text.Json.Serialization;

namespace ServiceBusLite.Management;

/// <summary>Exact, case-sensitive filters, except for the literal UTF-8 body substring.</summary>
public sealed record MessageSearchQuery(EntityId Entity, Subqueue Subqueue = Subqueue.Main,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString)]
    long? Sequence = null, string? MessageId = null, string? CorrelationId = null, string? Subject = null,
    DateTimeOffset? EnqueuedFrom = null, DateTimeOffset? EnqueuedBefore = null, int? DeliveryCount = null,
    string? ContentType = null, string? DeadLetterReason = null, string? PropertyName = null,
    PropertyValue? Property = null, string? BodyContains = null)
{
    internal bool Matches(MessageSummary row) =>
        (Sequence is null || row.Key.SequenceNumber == Sequence) &&
        (MessageId is null || row.MessageId == MessageId) &&
        (CorrelationId is null || row.CorrelationId == CorrelationId) &&
        (Subject is null || row.Subject == Subject) &&
        (EnqueuedFrom is null || row.EnqueuedAt >= EnqueuedFrom) &&
        (EnqueuedBefore is null || row.EnqueuedAt < EnqueuedBefore) &&
        (DeliveryCount is null || row.DeliveryCount == DeliveryCount) &&
        (ContentType is null || row.ContentType == ContentType) &&
        (DeadLetterReason is null || row.DeadLetterReason == DeadLetterReason);
}

/// <summary>Ascending sequence order within one subqueue. Resume with the same filters and NextSequence.</summary>
public sealed record MessageSearchPage(IReadOnlyList<MessageSummary> Items,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString)]
    long? NextSequence,
    int Scanned, int Stale, int NonText, int Oversized);

/// <summary>Optional fast search implementation that inspects stored messages in place.</summary>
public interface IMessageSearch
{
    Task<MessageSearchPage> SearchMessagesAsync(MessageSearchQuery query, long fromSequence,
        CancellationToken cancellationToken);
}

public static class MessageSearchOperations
{
    public const int MaxResults = 50;
    public const int MaxScanned = 1000;
    public const int MaxDetails = 100;
    public const int MaxBodyBytes = 256 * 1024;
    private static readonly UTF8Encoding StrictUtf8 = new(false, true);
    private static readonly SearchValues<char> InvalidControlCharacters = CreateInvalidControlCharacters();

    public static async Task<MessageSearchPage> SearchMessagesAsync(this IManagementReader reader,
        MessageSearchQuery query, long fromSequence, CancellationToken cancellationToken)
    {
        if (fromSequence < 0 || query.Sequence is <= 0 || query.DeliveryCount < 0 ||
            query.EnqueuedFrom >= query.EnqueuedBefore || (query.PropertyName is null) != (query.Property is null) ||
            query.PropertyName is "" || query.BodyContains is { Length: 0 or > 256 })
        {
            throw new ManagementException(ManagementError.InvalidRequest, "Invalid search filters.");
        }

        if (reader is IMessageSearch fastSearch)
        {
            return await fastSearch.SearchMessagesAsync(query, fromSequence, cancellationToken).ConfigureAwait(false);
        }

        var matches = new List<MessageSummary>();
        int scanned = 0, details = 0, stale = 0, nonText = 0, oversized = 0;
        long? next = query.Sequence ?? fromSequence;
        while (next is long start && !AtLimit())
        {
            cancellationToken.ThrowIfCancellationRequested();
            var page = await reader.ListMessagesAsync(new(query.Entity, query.Subqueue,
                FromSequence: start, Limit: query.Sequence.HasValue ? 1 : 100), cancellationToken);
            cancellationToken.ThrowIfCancellationRequested();
            next = query.Sequence.HasValue ? null : page.NextSequence;
            foreach (var row in page.Items)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (AtLimit())
                {
                    return Result(row.Key.SequenceNumber);
                }

                scanned++;
                if (!query.Matches(row))
                {
                    continue;
                }

                if (query.Property is not null || query.BodyContains is not null)
                {
                    details++;
                    var detail = await ReadCurrentAsync(reader, row, cancellationToken);
                    if (detail is null) { stale++; continue; }
                    if (query.PropertyName is { } name &&
                        detail.ApplicationProperties.GetValueOrDefault(name) != query.Property)
                    {
                        continue;
                    }

                    if (query.BodyContains is { } term)
                    {
                        if (detail.Body.Length > MaxBodyBytes) { oversized++; continue; }
                        var text = Text(detail);
                        if (text is null) { nonText++; continue; }
                        if (!text.Contains(term, StringComparison.Ordinal))
                        {
                            continue;
                        }
                    }
                }
                matches.Add(row);
            }
        }
        return Result(next);

        bool AtLimit() => scanned == MaxScanned || matches.Count == MaxResults || details == MaxDetails;
        MessageSearchPage Result(long? resume) => new(matches, resume, scanned, stale, nonText, oversized);
    }

    private static string? Text(MessageDetail detail)
    {
        if (detail.BodyKind is not ("data" or "value:string"))
        {
            return null;
        }

        try
        {
            var text = StrictUtf8.GetString(detail.Body.Span);
            return text.AsSpan().ContainsAny(InvalidControlCharacters) ? null : text;
        }
        catch (DecoderFallbackException) { return null; }
    }

    private static SearchValues<char> CreateInvalidControlCharacters()
    {
        var characters = new List<char>();
        for (int value = char.MinValue; value <= char.MaxValue; value++)
        {
            char character = (char)value;
            if (char.IsControl(character) && character is not ('\r' or '\n' or '\t'))
            {
                characters.Add(character);
            }
        }

        return SearchValues.Create(characters.ToArray());
    }

    internal static async Task<MessageDetail?> ReadCurrentAsync(IManagementReader reader, MessageSummary row,
        CancellationToken token)
    {
        try
        {
            var detail = await reader.GetMessageAsync(row.Key, token);
            token.ThrowIfCancellationRequested();
            var current = detail.Summary;
            // Detail decoding can fill missing summary fields from the AMQP envelope.
            return current.Key == row.Key && current.EnqueuedAt == row.EnqueuedAt &&
                (row.MessageId is null || current.MessageId == row.MessageId) &&
                current.State == row.State && current.DeliveryCount == row.DeliveryCount ? detail : null;
        }
        catch (ManagementException ex) when (ex.Error == ManagementError.NotFound) { return null; }
    }
}
