using Microsoft.Azure.Amqp.Framing;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Security;
using ServiceBusLite.Native.Transport;

namespace ServiceBusLite.Native.Transactions;

/// <summary>
/// Extension points for the native routing layer. Topic fan-out and named
/// forwarding targets can contribute all queues touched by a staged commit and
/// resolve named forwarding destinations for ordered queue locking.
/// </summary>
internal sealed class NativeTransactionRoutingHooks
{
    /// <summary>
    /// Resolves a ForwardTo or ForwardDeadLetteredMessagesTo address to a local
    /// queue. Returning <c>null</c> leaves the name unresolved.
    /// </summary>
    public Func<string, MessageQueue?>? ResolveTarget { get; init; }

    /// <summary>
    /// Adds queues that a commit originating at <paramref name="queue"/> may
    /// touch, such as topic subscription queues or dead-letter targets.
    /// </summary>
    public Action<MessageQueue, HashSet<MessageQueue>>? CollectTargets { get; init; }
}

internal sealed class NativeTransactionOptions
{
    /// <summary>Connection-scoped grants used to reauthorize at commit time.</summary>
    public NativeGrants? Grants { get; init; }

    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;

    /// <summary>
    /// Shared message store used to commit multiple durable queues in one SQLite
    /// transaction. Native listeners with durable queues should supply the same
    /// store instance they gave to the queues.
    /// </summary>
    public SqliteQueueStore? MessageStore { get; init; }

    /// <summary>Optional registry used to detect deleted or replaced entity bindings at commit.</summary>
    public NativeEntityRegistry? Registry { get; init; }

    public NativeTransactionRoutingHooks? Routing { get; init; }
}

/// <summary>One message routed to a queue by a staged transaction send.</summary>
internal readonly record struct NativeTransactionSend(
    MessageQueue Queue,
    Broker.Message Message,
    DateTimeOffset? ScheduledFor);

/// <summary>
/// A pre-routed staged send for future topic and forwarding support. The batch
/// may contain topic markers (<see cref="Broker.Message.PublishTopic"/>) and
/// subscription copies, matching <see cref="MessageQueue.ExpandForwarding"/>.
/// </summary>
internal sealed record NativeTransactionRoute(
    IReadOnlyList<NativeTransactionSend> Batch,
    IReadOnlyList<MessageQueue> SourceQueues,
    string? AuthorizationAddress = null,
    Func<Error?>? ValidateAtCommit = null);
