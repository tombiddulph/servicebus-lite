using Microsoft.Data.Sqlite;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Routing;
using ServiceBusLite.Management;

namespace ServiceBusLite.Administration;

public sealed partial class QueueMetadataStore
{
    internal (IReadOnlyList<QueueMetadata> Queues, IReadOnlyList<TopicMetadata> Topics) ReadTopology()
    {
        try
        {
            lock (_gate)
            {
                return (GetAll(), GetTopics());
            }
        }
        catch (SqliteException ex)
        {
            throw new ManagementException(AmqpStorageError.IsBusy(ex) ? ManagementError.Busy : ManagementError.Unavailable,
                "Cannot read broker metadata. Try again.");
        }
    }

    internal static bool MatchesSeed(QueueMetadata stored, QueueConfiguration queue) =>
        stored.DescriptionXml == CreateDescription(queue.Properties);

    internal void ValidateTopology(BrokerConfiguration config)
    {
        var names = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var queue in config.Queues)
        {
            ValidateQueueName(queue.Name, names);
        }

        foreach (var topic in config.Topics)
        {
            ValidateQueueName(topic.Name, names);
            var subscriptions = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (var subscription in topic.Subscriptions)
            {
                ValidateQueueName(subscription.Name, subscriptions);
                SubscriptionRouter.FromConfiguration(subscription, SqlOptions);
            }
        }
        ValidateForwardingTopology(
            config.Queues.Select(queue => new QueueMetadata(queue.Name, CreateDescription(queue.Properties))),
            config.Topics.Select(TopicMetadataOptionsMapper.FromConfiguration));
    }
}
