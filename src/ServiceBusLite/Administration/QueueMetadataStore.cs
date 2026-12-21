using Microsoft.Data.Sqlite;
using ServiceBusLite.Broker.Configuration;
using System.Xml;
using System.Xml.Linq;

namespace ServiceBusLite.Administration;

public sealed record QueueMetadata(string Name, string DescriptionXml);

public sealed class QueueMetadataStore : IDisposable
{
    private static readonly XNamespace ServiceBusNamespace =
        "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";
    private readonly object _gate = new();
    private readonly SqliteConnection _connection;
    internal string? DatabasePath { get; }
    // shortcut: admin-created topic metadata is volatile until topic persistence is implemented.
    private readonly Dictionary<string, TopicMetadata> _topics = new(StringComparer.OrdinalIgnoreCase);

    internal event Action<QueueMetadata>? Added;
    internal event Action<QueueMetadata>? Updated;
    internal event Action<string>? Removed;
    internal Func<string, Func<bool>, bool>? RemoveLiveQueue { get; set; }
    internal event Action<TopicMetadata>? TopicAdded;
    internal event Action<TopicMetadata>? TopicUpdated;
    internal event Action<string>? TopicRemoved;

    public QueueMetadataStore(string? databasePath = null)
    {
        if (databasePath is not null)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(databasePath);
        }
        DatabasePath = databasePath == ":memory:" ? null : databasePath;

        _connection = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = databasePath ?? ":memory:",
            Mode = SqliteOpenMode.ReadWriteCreate,
            Pooling = false
        }.ToString());
        try
        {
            _connection.Open();
            using var command = _connection.CreateCommand();
            if (DatabasePath is not null)
            {
                command.CommandText = "PRAGMA journal_mode=WAL;";
                command.ExecuteNonQuery();
            }

            command.CommandText = """
                CREATE TABLE IF NOT EXISTS queue_metadata (
                    normalized_name TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    description_xml TEXT NOT NULL
                ) WITHOUT ROWID;
                """;
            command.ExecuteNonQuery();
            if (DatabasePath is not null)
                Broker.SqliteQueueStore.EnsureSchema(_connection);
        }
        catch
        {
            _connection.Dispose();
            throw;
        }
    }

    public bool TryAdd(QueueMetadata queue)
    {
        lock (_gate)
        {
            if (_topics.ContainsKey(queue.Name))
                return false;
            using var command = _connection.CreateCommand();
            command.CommandText = """
                INSERT INTO queue_metadata (normalized_name, name, description_xml)
                VALUES ($key, $name, $description) ON CONFLICT(normalized_name) DO NOTHING;
                """;
            AddParameters(command, queue);
            if (command.ExecuteNonQuery() == 0)
                return false;
            Added?.Invoke(queue);
            return true;
        }
    }

    public void SeedQueues(BrokerConfiguration config, Action<string> warn)
    {
        ArgumentNullException.ThrowIfNull(config);
        ArgumentNullException.ThrowIfNull(warn);
        if (config.Topics is null)
        {
            throw new ArgumentException("Configuration topics cannot be null.", nameof(config));
        }

        if (config.Queues is null)
        {
            throw new ArgumentException("Configuration queues cannot be null.", nameof(config));
        }

        var names = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var configuredTopics = new List<TopicMetadata>(config.Topics.Count);
        foreach (var topic in config.Topics)
        {
            if (topic is null)
                throw new ArgumentException("Configuration contains a null topic.", nameof(config));
            ValidateQueueName(topic.Name, names);
            configuredTopics.Add(TopicMetadataOptionsMapper.FromConfiguration(topic));
            var subscriptions = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (var subscription in topic.Subscriptions)
            {
                ValidateQueueName(subscription.Name, subscriptions);
                // Reject invalid predicates before making any persistent changes.
                Broker.Routing.SubscriptionRouter.FromConfiguration(subscription);
            }
        }
        var topics = new HashSet<string>(names, StringComparer.OrdinalIgnoreCase);
        var queues = new List<QueueMetadata>(config.Queues.Count);
        foreach (var queue in config.Queues)
        {
            if (queue is null)
            {
                throw new ArgumentException("Configuration contains a null queue.", nameof(config));
            }

            ValidateQueueName(queue.Name, names);
            if (queue.Properties is null)
            {
                throw new ArgumentException("Configuration contains queue properties that are null.", nameof(config));
            }

            queues.Add(new QueueMetadata(queue.Name, CreateDescription(queue.Properties)));
        }

        lock (_gate)
        {
            foreach (var topic in topics)
                if (Get(topic) is not null)
                    throw new InvalidOperationException($"Topic '{topic}' conflicts with a persisted queue.");
            foreach (var topic in configuredTopics)
                if (_topics.TryGetValue(topic.Name, out var existing) && !existing.IsConfigurationOwned)
                    throw new InvalidOperationException($"Configured topic '{topic.Name}' conflicts with an admin-created topic.");
            foreach (var queue in queues)
                if (_topics.ContainsKey(queue.Name))
                    throw new InvalidOperationException($"Queue '{queue.Name}' conflicts with a topic.");
            using var transaction = _connection.BeginTransaction();
            try
            {
                using var select = _connection.CreateCommand();
                select.Transaction = transaction;
                select.CommandText = """
                    SELECT name, description_xml FROM queue_metadata WHERE normalized_name = $key;
                    """;
                var key = select.Parameters.Add("$key", SqliteType.Text);

                using var insert = _connection.CreateCommand();
                insert.Transaction = transaction;
                insert.CommandText = """
                    INSERT INTO queue_metadata (normalized_name, name, description_xml)
                    VALUES ($key, $name, $description);
                    """;
                var insertKey = insert.Parameters.Add("$key", SqliteType.Text);
                var insertName = insert.Parameters.Add("$name", SqliteType.Text);
                var insertDescription = insert.Parameters.Add("$description", SqliteType.Text);

                foreach (var queue in queues)
                {
                    key.Value = Normalize(queue.Name);
                    using var reader = select.ExecuteReader();
                    if (reader.Read())
                    {
                        var existing = new QueueMetadata(reader.GetString(0), reader.GetString(1));
                        reader.Close();
                        if (!string.Equals(existing.Name, queue.Name, StringComparison.OrdinalIgnoreCase) ||
                            !string.Equals(existing.DescriptionXml, queue.DescriptionXml, StringComparison.Ordinal))
                        {
                            warn($"Configured queue '{queue.Name}' differs from stored metadata; leaving the stored queue unchanged.");
                        }

                        continue;
                    }

                    reader.Close();
                    insertKey.Value = Normalize(queue.Name);
                    insertName.Value = queue.Name;
                    insertDescription.Value = queue.DescriptionXml;
                    insert.ExecuteNonQuery();
                }

                transaction.Commit();
                foreach (var topic in configuredTopics)
                    _topics[topic.Name] = topic;
            }
            catch
            {
                transaction.Rollback();
                throw;
            }
        }
    }

    public QueueMetadata? Get(string name)
    {
        lock (_gate)
        {
            using var command = _connection.CreateCommand();
            command.CommandText = """
                SELECT name, description_xml FROM queue_metadata WHERE normalized_name = $key;
                """;
            command.Parameters.AddWithValue("$key", Normalize(name));
            using var reader = command.ExecuteReader();
            return reader.Read() ? new QueueMetadata(reader.GetString(0), reader.GetString(1)) : null;
        }
    }

    public IReadOnlyList<QueueMetadata> GetAll()
    {
        lock (_gate)
        {
            using var command = _connection.CreateCommand();
            command.CommandText = "SELECT name, description_xml FROM queue_metadata;";
            using var reader = command.ExecuteReader();
            var queues = new List<QueueMetadata>();
            while (reader.Read())
            {
                queues.Add(new QueueMetadata(reader.GetString(0), reader.GetString(1)));
            }

            return queues.OrderBy(queue => queue.Name, StringComparer.OrdinalIgnoreCase).ToArray();
        }
    }

    internal TopicMetadata? GetTopic(string name)
    {
        lock (_gate)
            return _topics.GetValueOrDefault(name);
    }

    internal IReadOnlyList<TopicMetadata> GetTopics()
    {
        lock (_gate)
            return _topics.Values.OrderBy(topic => topic.Name, StringComparer.OrdinalIgnoreCase).ToArray();
    }

    internal TopicMutationResult TryAddTopic(TopicMetadata topic)
    {
        lock (_gate)
        {
            if (_topics.ContainsKey(topic.Name) || Get(topic.Name) is not null)
                return TopicMutationResult.AlreadyExists;

            _topics.Add(topic.Name, topic);
            try
            {
                TopicAdded?.Invoke(topic);
            }
            catch
            {
                _topics.Remove(topic.Name);
                TopicRemoved?.Invoke(topic.Name);
                throw;
            }

            return TopicMutationResult.Success;
        }
    }

    internal TopicMutationResult TryUpdateTopic(TopicMetadata topic)
    {
        lock (_gate)
        {
            if (!_topics.TryGetValue(topic.Name, out var existing))
                return TopicMutationResult.NotFound;
            if (existing.IsConfigurationOwned)
                return TopicMutationResult.ConfigurationOwned;

            _topics[topic.Name] = topic;
            try
            {
                TopicUpdated?.Invoke(topic);
            }
            catch
            {
                _topics[topic.Name] = existing;
                TopicUpdated?.Invoke(existing);
                throw;
            }

            return TopicMutationResult.Success;
        }
    }

    internal TopicMutationResult TryRemoveTopic(string name)
    {
        lock (_gate)
        {
            if (!_topics.TryGetValue(name, out var existing))
                return TopicMutationResult.NotFound;
            if (existing.IsConfigurationOwned)
                return TopicMutationResult.ConfigurationOwned;

            _topics.Remove(name);
            try
            {
                TopicRemoved?.Invoke(name);
            }
            catch
            {
                _topics.Add(name, existing);
                TopicAdded?.Invoke(existing);
                throw;
            }

            return TopicMutationResult.Success;
        }
    }

    public bool TryUpdate(QueueMetadata queue)
    {
        lock (_gate)
        {
            using var command = _connection.CreateCommand();
            command.CommandText = """
                UPDATE queue_metadata SET name = $name, description_xml = $description
                WHERE normalized_name = $key;
                """;
            AddParameters(command, queue);
            if (command.ExecuteNonQuery() == 0)
                return false;
            Updated?.Invoke(queue);
            return true;
        }
    }

    public bool TryRemove(string name)
    {
        lock (_gate)
        {
            var removed = RemoveLiveQueue is { } remove
                ? remove(name, DeleteMetadataAndMessages)
                : DeleteMetadataAndMessages();
            if (removed)
                Removed?.Invoke(name);
            return removed;
        }

        bool DeleteMetadataAndMessages()
        {
            using var transaction = _connection.BeginTransaction();
            using var command = _connection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText = "DELETE FROM queue_metadata WHERE normalized_name = $key;";
            var key = Normalize(name);
            command.Parameters.AddWithValue("$key", key);
            if (command.ExecuteNonQuery() == 0)
                return false;
            if (DatabasePath is not null)
                Broker.SqliteQueueStore.DeleteAll(transaction, key, key + "/$DEADLETTERQUEUE");
            transaction.Commit();
            return true;
        }
    }

    public void Dispose()
    {
        lock (_gate)
        {
            _connection.Dispose();
        }
    }

    private static string Normalize(string name) => name.ToUpperInvariant();

    private static void ValidateQueueName(string name, HashSet<string> names)
    {
        if (string.IsNullOrWhiteSpace(name) ||
            name.StartsWith('$') ||
            name.Equals("health", StringComparison.OrdinalIgnoreCase) ||
            name.Contains('/') ||
            name.Contains('\\') ||
            name.Any(character => char.IsWhiteSpace(character) || char.IsControl(character)))
        {
            throw new ArgumentException("Configuration contains an invalid queue name.", "config");
        }

        if (!names.Add(name))
        {
            throw new ArgumentException("Configuration contains duplicate queue names.", "config");
        }
    }

    private static string CreateDescription(QueueProperties properties)
    {
        var elements = new List<XElement>();
        AddDuration(elements, "LockDuration", properties.LockDuration);
        AddBoolean(elements, "RequiresDuplicateDetection", properties.RequiresDuplicateDetection);
        AddBoolean(elements, "RequiresSession", properties.RequiresSession);
        AddDuration(elements, "DefaultMessageTimeToLive", properties.DefaultMessageTimeToLive);
        AddBoolean(elements, "DeadLetteringOnMessageExpiration", properties.DeadLetteringOnMessageExpiration);
        AddDuration(elements, "DuplicateDetectionHistoryTimeWindow", properties.DuplicateDetectionHistoryTimeWindow);
        if (properties.MaxDeliveryCount is { } maxDeliveryCount)
        {
            elements.Add(new XElement(ServiceBusNamespace + "MaxDeliveryCount", XmlConvert.ToString(maxDeliveryCount)));
        }

        if (!string.IsNullOrEmpty(properties.ForwardTo))
        {
            elements.Add(new XElement(ServiceBusNamespace + "ForwardTo", properties.ForwardTo));
        }

        if (!string.IsNullOrEmpty(properties.ForwardDeadLetteredMessagesTo))
        {
            elements.Add(new XElement(ServiceBusNamespace + "ForwardDeadLetteredMessagesTo", properties.ForwardDeadLetteredMessagesTo));
        }

        return new XElement(ServiceBusNamespace + "QueueDescription", elements).ToString(SaveOptions.DisableFormatting);
    }

    private static void AddDuration(List<XElement> elements, string name, TimeSpan? value)
    {
        if (value is { } duration)
        {
            elements.Add(new XElement(ServiceBusNamespace + name, XmlConvert.ToString(duration)));
        }
    }

    private static void AddBoolean(List<XElement> elements, string name, bool? value)
    {
        if (value is { } boolean)
        {
            elements.Add(new XElement(ServiceBusNamespace + name, XmlConvert.ToString(boolean)));
        }
    }

    private static void AddParameters(SqliteCommand command, QueueMetadata queue)
    {
        command.Parameters.AddWithValue("$key", Normalize(queue.Name));
        command.Parameters.AddWithValue("$name", queue.Name);
        command.Parameters.AddWithValue("$description", queue.DescriptionXml);
    }
}
