using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;

namespace ServiceBusLite.Administration;

internal sealed record MetadataQueueSnapshot(string Name, string DescriptionXml, DateTimeOffset? LastActivity);

internal sealed record MetadataTopicSnapshot(
    string Name,
    string DescriptionXml,
    TopicConfiguration Configuration,
    bool IsConfigurationOwned,
    DateTimeOffset? LastActivity,
    IReadOnlyDictionary<string, DateTimeOffset> SubscriptionActivity);

internal sealed record DuplicateHistoryEntry(string EntityName, string MessageId, DateTimeOffset ExpiresAt);

internal sealed record MetadataDivergenceSnapshot(
    string Kind,
    string TopicKey,
    string SubscriptionKey,
    string RuleKey);

internal sealed record MetadataSnapshot(
    string NamespaceName,
    IReadOnlyList<MetadataQueueSnapshot> Queues,
    IReadOnlyList<MetadataTopicSnapshot> Topics,
    IReadOnlyList<DuplicateHistoryEntry> Duplicates,
    IReadOnlyList<MetadataDivergenceSnapshot> Divergence,
    IReadOnlyDictionary<string, string> AppliedQueueDescriptions,
    IReadOnlyList<string> AppliedTopicNames);

/// <summary>Deep process-local broker state captured by a named snapshot.</summary>
internal sealed class BrokerStateSnapshot
{
    public BrokerStateSnapshot(
        string name,
        DateTimeOffset createdAtUtc,
        MetadataSnapshot metadata,
        IReadOnlyDictionary<string, MessageQueueSnapshot> queues)
    {
        Name = name;
        CreatedAtUtc = createdAtUtc;
        Metadata = metadata;
        Queues = queues;
        int subscriptionCount = 0;
        foreach (var topic in metadata.Topics)
        {
            subscriptionCount += topic.Configuration.Subscriptions.Count;
        }

        int messageCount = 0;
        foreach (var queue in queues.Values)
        {
            messageCount += queue.Messages.Count;
        }

        Info = new SnapshotInfo(name, createdAtUtc, metadata.Queues.Count, metadata.Topics.Count,
            subscriptionCount, messageCount);
    }

    public string Name { get; }

    public DateTimeOffset CreatedAtUtc { get; }

    public MetadataSnapshot Metadata { get; }

    public IReadOnlyDictionary<string, MessageQueueSnapshot> Queues { get; }

    public SnapshotInfo Info { get; }
}
