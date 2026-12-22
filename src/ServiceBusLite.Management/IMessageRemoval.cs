using System.Text.Json.Serialization;

namespace ServiceBusLite.Management;

public interface IMessageRemoval
{
    IRemovalSession CreateRemovalSession();
}

/// <summary>A session holds one pending review, replaced on preview and consumed on confirmation.</summary>
public interface IRemovalSession
{
    RemovalReview Preview(RemovalSelection selection, CancellationToken cancellationToken);
    RemovalOutcome Remove(ConfirmRemoval confirmation, CancellationToken cancellationToken);
    RedriveReview PreviewRedrive(RemovalSelection selection, CancellationToken cancellationToken);
    IReadOnlyList<RedriveResult> Redrive(ConfirmRemoval confirmation, CancellationToken cancellationToken,
        Action<RedriveResult>? progress = null);
}

public sealed record RemovalSelection(EntityId Entity, Subqueue Subqueue,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString)]
    IReadOnlyList<long> SequenceNumbers);

public sealed record ConfirmRemoval(Guid ReviewId, EntityId Entity, Subqueue Subqueue, string Confirmation);

public sealed record RedriveReview(Guid ReviewId, DateTimeOffset ExpiresAt, EntityId Destination,
    IReadOnlyList<RedriveItem> Items);

public sealed record RedriveItem(
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString)] long SequenceNumber,
    IReadOnlyDictionary<string, int> Copies, string? Exclusion = null);

public enum RedriveOutcome { Committed, Skipped, Failed, Unknown, Cancelled }

public sealed record RedriveResult(
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString)] long SequenceNumber,
    RedriveOutcome Outcome,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString)] long? NewSequenceNumber = null);

public sealed record RemovalReview(Guid ReviewId, DateTimeOffset ExpiresAt,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString)] IReadOnlyList<long> Eligible,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString)] IReadOnlyList<long> Skipped,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString)] IReadOnlyList<long> Stale);

public sealed record RemovalOutcome(
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString)] IReadOnlyList<long> Removed,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString)] IReadOnlyList<long> Skipped,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString)] IReadOnlyList<long> Stale);
