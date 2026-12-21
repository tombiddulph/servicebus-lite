namespace ServiceBusLite.Diagnostics;

/// <summary>Live AMQP objects with host-local IDs. Sessions are protocol sessions, including those used for control links.</summary>
public sealed record AmqpSnapshot(
    IReadOnlyList<AmqpConnectionSnapshot> Connections,
    IReadOnlyList<AmqpSessionSnapshot> Sessions,
    IReadOnlyList<AmqpLinkSnapshot> Links,
    bool IsTruncated);

public readonly record struct AmqpConnectionSnapshot(
    long Id, string? ContainerIdHash, string? RemoteEndpoint, DateTimeOffset StartedUtc, DateTimeOffset LastActivityUtc);

public readonly record struct AmqpSessionSnapshot(
    long Id, long ConnectionId, DateTimeOffset StartedUtc, DateTimeOffset LastActivityUtc);

/// <summary>
/// Data links only. Role is the client's. DeliveryCount counts observed receives or send attempts, not settlements.
/// AMQPNetLite's listener does not expose remaining credit or an unsettled count.
/// </summary>
public readonly record struct AmqpLinkSnapshot(
    long Id, long AmqpSessionId, string Role, string? EntityPath, DateTimeOffset StartedUtc,
    DateTimeOffset LastActivityUtc, long DeliveryCount)
{
    public int? Credit => null;
    public int? UnsettledCount => null;
}
