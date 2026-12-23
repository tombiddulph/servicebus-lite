using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace ServiceBusLite.Management;

public static class MessageExport
{
    public const int MaxBytes = 8 * 1024 * 1024;

    /// <summary>
    /// Writes a JSON array with decimal sequence strings, AMQP type/value pairs and base64 body bytes.
    /// Returns skipped stale sequences. Only publish the destination after successful completion.
    /// </summary>
    public static async Task<IReadOnlyList<long>> ExportSelectedAsync(this IManagementReader reader,
        IReadOnlyList<MessageSummary> selected, Stream destination, CancellationToken cancellationToken)
    {
        if (selected.Count is 0 or > MessageSearchOperations.MaxResults)
        {
            throw new ManagementException(ManagementError.InvalidRequest, "Invalid export selection.");
        }

        var stale = new List<long>();
        using var writer = new Utf8JsonWriter(destination);
        writer.WriteStartArray();
        foreach (var row in selected)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var detail = await MessageSearchOperations.ReadCurrentAsync(reader, row, cancellationToken);
            if (detail is null)
            {
                stale.Add(row.Key.SequenceNumber);
                continue;
            }

            var summary = detail.Summary;
            var key = summary.Key;
            JsonSerializer.Serialize(writer, new MessageExportItem(
                new MessageExportEntity(key.Entity.Kind.ToString(), key.Entity.Name, key.Entity.Topic),
                key.Subqueue.ToString(),
                key.SequenceNumber.ToString(CultureInfo.InvariantCulture),
                summary.State.ToString(),
                summary.EnqueuedAt,
                summary.DeliveryCount,
                summary.EncodedSize,
                summary.MessageId,
                summary.CorrelationId,
                summary.Subject,
                summary.ContentType,
                summary.ExpiresAt,
                summary.LockedUntil,
                summary.ScheduledFor,
                summary.DeadLetterReason,
                detail.DeadLetterDescription,
                detail.SystemProperties,
                detail.ApplicationProperties,
                detail.Annotations.Where(p => !IsLockToken(p.Key)).ToDictionary(),
                detail.BodyKind,
                detail.DataSectionLengths,
                detail.Body), MessageExportJsonContext.Default.MessageExportItem);
            if (writer.BytesCommitted + writer.BytesPending >= MaxBytes)
            {
                throw new ManagementException(ManagementError.InvalidRequest, "Export exceeds 8 MiB.");
            }
        }
        writer.WriteEndArray();
        await writer.FlushAsync(cancellationToken);
        return stale;
    }

    private static bool IsLockToken(string key) =>
        key.Equals("lock-token", StringComparison.OrdinalIgnoreCase) ||
        key.Equals("x-opt-lock-token", StringComparison.OrdinalIgnoreCase) ||
        key.Equals("com.microsoft:lock-token", StringComparison.OrdinalIgnoreCase);
}

internal sealed record MessageExportEntity(string Kind, string Name, string? Topic);

internal sealed record MessageExportItem(
    MessageExportEntity Entity,
    string Subqueue,
    string SequenceNumber,
    string State,
    DateTimeOffset EnqueuedAt,
    int DeliveryCount,
    int EncodedSize,
    string? MessageId,
    string? CorrelationId,
    string? Subject,
    string? ContentType,
    DateTimeOffset? ExpiresAt,
    DateTimeOffset? LockedUntil,
    DateTimeOffset? ScheduledFor,
    string? DeadLetterReason,
    string? DeadLetterDescription,
    IReadOnlyDictionary<string, PropertyValue> SystemProperties,
    IReadOnlyDictionary<string, PropertyValue> ApplicationProperties,
    IReadOnlyDictionary<string, PropertyValue> Annotations,
    string BodyKind,
    IReadOnlyList<int>? DataSectionLengths,
    ReadOnlyMemory<byte> Body);

[JsonSerializable(typeof(MessageExportItem))]
internal sealed partial class MessageExportJsonContext : JsonSerializerContext;
