using System.Buffers;
using System.Xml;
using System.Xml.Linq;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;

namespace ServiceBusLite.Administration;

public sealed record QueueMetadata(string Name, string DescriptionXml);

public sealed partial class QueueMetadataStore : IDisposable
{
    internal static readonly XNamespace ServiceBusNamespace =
        "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";
    private static readonly SearchValues<char> InvalidEntityNameCharacters = CreateInvalidEntityNameCharacters();
    private readonly Lock _gate = new();
    private readonly Broker.SqliteWriteGate.Lease? _writeGate;
    private readonly SqliteConnection _connection;
    private FileStream? _writerLease;
    internal SqlOptions SqlOptions { get; }
    internal Broker.SqliteSynchronousMode SqliteSynchronous { get; }
    internal string? DatabasePath { get; }
    internal Lock QueueSync { get; } = new();
    internal bool IsMetadataLockHeld => _gate.IsHeldByCurrentThread;
    internal TimeProvider Clock { get; set; } = TimeProvider.System;
    internal Action<string, string?, DateTimeOffset>? EntityTouched { get; set; }
    internal Action<Management.MissingEntityOperation, Management.MissingEntityType, string>? MissingEntityObserved { get; set; }
    internal string NamespaceName { get; private set; } = "local";
    internal Func<string, RuntimeCounts>? ReadCounts { get; set; }
    private readonly Dictionary<string, TopicMetadata> _topics = [with(StringComparer.OrdinalIgnoreCase)];
    private readonly Dictionary<string, Dictionary<string, string>> _versions = [with(StringComparer.OrdinalIgnoreCase)];

    // Check the version and perform the mutation under the same lock as SDK writes, before QueueSync.
    internal T WithMetadataLock<T>(Func<T> action)
    {
        lock (_gate)
        {
            return action();
        }
    }

    internal string VersionOf(string name, string? subscription = null)
    {
        lock (_gate)
        {
            if (!_versions.TryGetValue(name, out var versions))
            {
                _versions[name] = versions = [with(StringComparer.OrdinalIgnoreCase)];
            }

            if (!versions.TryGetValue(subscription ?? "", out var version))
            {
                versions[subscription ?? ""] = version = Guid.NewGuid().ToString("N");
            }

            return version;
        }
    }

    internal event Action<QueueMetadata>? Added;
    internal event Action<QueueMetadata>? Updated;
    internal event Action<string>? Removed;
    internal Func<string, Func<bool>, bool>? RemoveLiveQueue { get; set; }
    internal Func<string, Func<bool>, bool>? RemoveLiveTopic { get; set; }
    internal event Action<TopicMetadata>? TopicAdded;
    internal Action<TopicMetadata, Action>? UpdateLiveTopic { get; set; }
    internal event Action<string>? TopicRemoved;

    internal static QueueMetadataStore OpenForHost(string? databasePath, SqlOptions? sqlOptions = null,
        Broker.SqliteSynchronousMode sqliteSynchronous = Broker.SqliteSynchronousMode.Normal)
    {
        if (databasePath is null or ":memory:")
        {
            return new QueueMetadataStore(databasePath, sqlOptions, sqliteSynchronous);
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(databasePath);
        FileStream lease;
        try
        {
            // Keep the file across restarts. Unlinking on close could let two writers lock different inodes.
            lease = new FileStream(databasePath + ".lock", FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            throw new InvalidOperationException(
                "SQLite error: cannot acquire exclusive storage access. Check file permissions, dispose the other " +
                "host or choose a unique database path (DatabasePath or SERVICEBUSLITE_METADATA_PATH).", ex);
        }

        try
        {
            return new QueueMetadataStore(databasePath, sqlOptions, sqliteSynchronous) { _writerLease = lease };
        }
        catch
        {
            lease.Dispose();
            throw;
        }
    }

    public QueueMetadataStore(string? databasePath = null, SqlOptions? sqlOptions = null,
        Broker.SqliteSynchronousMode sqliteSynchronous = Broker.SqliteSynchronousMode.Normal)
    {
        SqlOptions = sqlOptions ?? new SqlOptions();
        if (!Enum.IsDefined(sqliteSynchronous))
        {
            throw new ArgumentOutOfRangeException(nameof(sqliteSynchronous));
        }

        SqliteSynchronous = sqliteSynchronous;
        if (databasePath is not null)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(databasePath);
        }
        DatabasePath = databasePath == ":memory:" ? null : databasePath;

        _writeGate = DatabasePath is null ? null : Broker.SqliteWriteGate.Acquire(DatabasePath);
        _connection = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = databasePath ?? ":memory:",
            Mode = SqliteOpenMode.ReadWriteCreate,
            Pooling = false,
            DefaultTimeout = Broker.SqliteQueueStore.BusyTimeoutSeconds,
        }.ToString());
        try
        {
            _connection.Open();
            using var command = _connection.CreateCommand();
            Broker.SqliteQueueStore.ConfigureBusyTimeout(command);
            using (EnterWriteGate())
            {
                if (DatabasePath is not null)
                {
                    Broker.SqliteQueueStore.ConfigureWal(command, sqliteSynchronous);
                }

                command.CommandText = """
                    CREATE TABLE IF NOT EXISTS queue_metadata (
                        normalized_name TEXT PRIMARY KEY,
                        name TEXT NOT NULL,
                        description_xml TEXT NOT NULL,
                        last_activity_at INTEGER
                    ) WITHOUT ROWID;

                    CREATE TABLE IF NOT EXISTS admin_topic_metadata (
                        normalized_name TEXT PRIMARY KEY,
                        name TEXT NOT NULL,
                        description_xml TEXT NOT NULL,
                        last_activity_at INTEGER
                    ) WITHOUT ROWID;

                    CREATE TABLE IF NOT EXISTS admin_subscription_metadata (
                        topic_key TEXT NOT NULL,
                        normalized_name TEXT NOT NULL,
                        name TEXT NOT NULL,
                        description_xml TEXT NOT NULL,
                        create_default_rule_when_empty INTEGER NOT NULL,
                        ordinal INTEGER NOT NULL,
                        last_activity_at INTEGER,
                        PRIMARY KEY (topic_key, normalized_name)
                    ) WITHOUT ROWID;

                    CREATE TABLE IF NOT EXISTS admin_rule_metadata (
                        topic_key TEXT NOT NULL,
                        subscription_key TEXT NOT NULL,
                        normalized_name TEXT NOT NULL,
                        name TEXT NOT NULL,
                        description_xml TEXT NOT NULL,
                        ordinal INTEGER NOT NULL,
                        PRIMARY KEY (topic_key, subscription_key, normalized_name)
                    ) WITHOUT ROWID;

                    CREATE TABLE IF NOT EXISTS config_diverged (
                        kind TEXT NOT NULL,
                        topic_key TEXT NOT NULL,
                        subscription_key TEXT NOT NULL,
                        rule_key TEXT NOT NULL,
                        PRIMARY KEY (kind, topic_key, subscription_key, rule_key)
                    ) WITHOUT ROWID;
                    """;
                command.ExecuteNonQuery();
                EnsureActivityColumn(_connection, "queue_metadata");
                EnsureActivityColumn(_connection, "admin_topic_metadata");
                EnsureActivityColumn(_connection, "admin_subscription_metadata");
                if (DatabasePath is not null)
                {
                    Broker.SqliteQueueStore.EnsureSchema(_connection);
                }
            }

            LoadConfigurationDivergence();
            LoadAdminTopics();
            LoadForwardingIndex();
        }
        catch
        {
            _connection.Dispose();
            _writeGate?.Dispose();
            throw;
        }
    }

    public bool TryAdd(QueueMetadata queue) => TryAdd(queue, validateForwarding: true);

    internal bool AddQueueForConfiguration(QueueMetadata queue) => TryAdd(queue, validateForwarding: false);

    private bool TryAdd(QueueMetadata queue, bool validateForwarding)
    {
        lock (_gate)
        {
            if (_topics.ContainsKey(queue.Name) || _forwardingBySource.ContainsKey(queue.Name))
            {
                return false;
            }

            var links = ReadQueueForwardLinks(queue);
            if (validateForwarding)
            {
                ValidateEntityForwardingUpdate(queue.Name, links);
            }

            using (EnterWriteGate())
            {
                using var command = _connection.CreateCommand();
                command.CommandText = """
                    INSERT INTO queue_metadata (normalized_name, name, description_xml, last_activity_at)
                    VALUES ($key, $name, $description, $activity) ON CONFLICT(normalized_name) DO NOTHING;
                    """;
                AddParameters(command, queue);
                command.Parameters.AddWithValue("$activity", Clock.GetUtcNow().UtcTicks);
                if (command.ExecuteNonQuery() == 0)
                {
                    return false;
                }
            }

            SetForwardingEntry(queue.Name, isTopic: false, links);
            Added?.Invoke(queue);
            return true;
        }
    }

    public void SeedQueues(BrokerConfiguration config, Action<string> warn)
    {
        ArgumentNullException.ThrowIfNull(config);
        ArgumentNullException.ThrowIfNull(warn);
        var (queues, configuredTopics) = BuildConfiguredEntities(config);

        foreach (var topic in configuredTopics)
        {
            if (topic.Configuration.Properties.EnablePartitioning == true)
            {
                warn($"Configured topic '{topic.Name}' enables partitioning; partitioning is accepted as compatibility metadata and is not simulated.");
            }
        }

        foreach (var queue in config.Queues)
        {
            if (queue.Properties.EnablePartitioning == true)
            {
                warn($"Configured queue '{queue.Name}' enables partitioning; partitioning is accepted as compatibility metadata and is not simulated.");
            }
        }

        lock (_gate)
        {
            var desiredTopicNames = configuredTopics
                .Select(topic => topic.Name)
                .ToHashSet(StringComparer.OrdinalIgnoreCase);
            foreach (string topicName in desiredTopicNames)
            {
                if (Get(topicName) is not null)
                {
                    throw new InvalidOperationException($"Topic '{topicName}' conflicts with a persisted queue.");
                }
            }

            foreach (var topic in configuredTopics)
            {
                if (_topics.TryGetValue(topic.Name, out var existing) && !existing.IsConfigurationOwned)
                {
                    throw new InvalidOperationException($"Configured topic '{topic.Name}' conflicts with an admin-created topic.");
                }
            }

            foreach (var queue in queues)
            {
                if (_topics.ContainsKey(queue.Name))
                {
                    throw new InvalidOperationException($"Queue '{queue.Name}' conflicts with a topic.");
                }
            }

            var warnings = new List<string>();
            var finalTopics = new List<TopicMetadata>(configuredTopics.Count);
            foreach (var desired in configuredTopics)
            {
                if (_topics.TryGetValue(desired.Name, out var existing))
                {
                    finalTopics.Add(MergeConfiguredTopic(existing, desired, runtimeReload: false, warnings));
                    continue;
                }

                if (HasAnyDivergence(desired.Name))
                {
                    continue;
                }

                finalTopics.Add(desired);
            }

            var seededQueueLinks = new Dictionary<string, IReadOnlyList<ForwardingLink>>(
                queues.Count, StringComparer.OrdinalIgnoreCase);
            var validationNodes = new List<ForwardingNode>(_forwardingBySource.Count + queues.Count + finalTopics.Count);
            foreach (var entry in _forwardingBySource.Values)
            {
                if (entry.IsTopic && desiredTopicNames.Contains(entry.Name))
                {
                    continue;
                }

                validationNodes.Add(new(entry.Name, entry.Links));
            }

            foreach (var queue in queues)
            {
                if (_forwardingBySource.ContainsKey(queue.Name))
                {
                    continue;
                }

                var links = ReadQueueForwardLinks(queue);
                seededQueueLinks[queue.Name] = links;
                validationNodes.Add(new(queue.Name, links));
            }

            var finalTopicLinks = new List<(TopicMetadata Topic, IReadOnlyList<ForwardingLink> Links)>(finalTopics.Count);
            foreach (var topic in finalTopics)
            {
                var links = ReadSubscriptionForwardLinks(topic);
                finalTopicLinks.Add((topic, links));
                validationNodes.Add(new(topic.Name, links));
            }

            ValidateForwardingNodes(validationNodes);

            var insertedQueues = new List<QueueMetadata>();
            var queueWarnings = new List<string>();
            using (var select = _connection.CreateCommand())
            {
                select.CommandText = """
                    SELECT name, description_xml FROM queue_metadata WHERE normalized_name = $key;
                    """;
                var key = select.Parameters.Add("$key", SqliteType.Text);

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
                            queueWarnings.Add($"Configured queue '{queue.Name}' differs from stored metadata; leaving the stored queue unchanged.");
                        }

                        continue;
                    }

                    reader.Close();
                    insertedQueues.Add(queue);
                }
            }

            foreach (string warning in queueWarnings)
            {
                warn(warning);
            }

            foreach (string warning in warnings)
            {
                warn(warning);
            }

            if (insertedQueues.Count > 0)
            {
                using var scope = BeginWriteTransaction();
                var transaction = scope.Transaction!;
                try
                {
                    using var insert = _connection.CreateCommand();
                    insert.Transaction = transaction;
                    insert.CommandText = """
                        INSERT INTO queue_metadata (normalized_name, name, description_xml, last_activity_at)
                        VALUES ($key, $name, $description, $activity);
                        """;
                    var insertKey = insert.Parameters.Add("$key", SqliteType.Text);
                    var insertName = insert.Parameters.Add("$name", SqliteType.Text);
                    var insertDescription = insert.Parameters.Add("$description", SqliteType.Text);
                    var insertActivity = insert.Parameters.Add("$activity", SqliteType.Integer);
                    var seededAt = Clock.GetUtcNow().UtcTicks;

                    foreach (var queue in insertedQueues)
                    {
                        insertKey.Value = Normalize(queue.Name);
                        insertName.Value = queue.Name;
                        insertDescription.Value = queue.DescriptionXml;
                        insertActivity.Value = seededAt;
                        insert.ExecuteNonQuery();
                    }

                    scope.Commit();
                }
                catch
                {
                    transaction.Rollback();
                    throw;
                }
            }

            NamespaceName = config.NamespaceName;
            foreach (var queue in insertedQueues)
            {
                SetForwardingEntry(queue.Name, isTopic: false,
                    seededQueueLinks.TryGetValue(queue.Name, out var links)
                        ? links
                        : ReadQueueForwardLinks(queue));
            }

            foreach (var (topic, links) in finalTopicLinks)
            {
                _topics[topic.Name] = topic;
                SetForwardingEntry(topic.Name, isTopic: true, links);
                _versions.Remove(topic.Name);
            }

            _appliedQueueDescriptions.Clear();
            foreach (var queue in queues)
            {
                _appliedQueueDescriptions[queue.Name] = queue.DescriptionXml;
            }

            _appliedTopicNames.Clear();
            foreach (var topic in configuredTopics)
            {
                _appliedTopicNames.Add(topic.Name);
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

            return [.. queues.OrderBy(queue => queue.Name, StringComparer.OrdinalIgnoreCase)];
        }
    }

    internal TopicMetadata? GetTopic(string name)
    {
        lock (_gate)
        {
            return _topics.GetValueOrDefault(name);
        }
    }

    internal IReadOnlyList<TopicMetadata> GetTopics()
    {
        lock (_gate)
        {
            return [.. _topics.Values.OrderBy(topic => topic.Name, StringComparer.OrdinalIgnoreCase)];
        }
    }

    internal TopicMutationResult TryAddSubscription(string topicName, SubscriptionConfiguration subscription) =>
        MutateAdminTopic(topicName, configuration =>
        {
            if (configuration.Subscriptions.Any(existing =>
                string.Equals(existing.Name, subscription.Name, StringComparison.OrdinalIgnoreCase)))
            {
                return (TopicMutationResult.AlreadyExists, null);
            }

            return (TopicMutationResult.Success, configuration with
            {
                Subscriptions = [.. configuration.Subscriptions, subscription]
            });
        },
        touchedSubscription: subscription.Name,
        validateForwarding: subscription.Properties.ForwardTo is not null ||
            subscription.Properties.ForwardDeadLetteredMessagesTo is not null,
        incrementalSave: (transaction, existing, updated, nowTicks) =>
            SaveAddedSubscriptionIncremental(transaction, existing, updated, subscription, nowTicks));

    internal TopicMutationResult TryUpdateSubscription(string topicName, SubscriptionConfiguration subscription) =>
        MutateAdminTopic(topicName, configuration =>
        {
            var index = IndexOf(configuration.Subscriptions, subscription.Name, item => item.Name);
            if (index < 0)
            {
                return (TopicMutationResult.NotFound, null);
            }

            var existing = configuration.Subscriptions[index];
            var updated = existing with { Properties = subscription.Properties };
            return (TopicMutationResult.Success, configuration with
            {
                Subscriptions = Replace(configuration.Subscriptions, index, updated)
            });
        },
        touchedSubscription: subscription.Name,
        validateForwarding: subscription.Properties.ForwardTo is not null ||
            subscription.Properties.ForwardDeadLetteredMessagesTo is not null,
        incrementalSave: (transaction, _, updated, nowTicks) =>
            SaveUpdatedSubscriptionIncremental(transaction, updated, subscription.Name, nowTicks));

    internal TopicMutationResult TryRemoveSubscription(string topicName, string subscriptionName) =>
        TryRemoveSubscription(topicName, subscriptionName, touchTopicActivity: true);

    internal TopicMutationResult TryRemoveSubscription(
        string topicName,
        string subscriptionName,
        bool touchTopicActivity) =>
        MutateAdminTopic(topicName, configuration =>
        {
            var index = IndexOf(configuration.Subscriptions, subscriptionName, item => item.Name);
            return index < 0
                ? (TopicMutationResult.NotFound, null)
                : (TopicMutationResult.Success, configuration with
                {
                    Subscriptions = [.. configuration.Subscriptions.Where((_, itemIndex) => itemIndex != index)]
                });
        },
        touchTopicActivity: touchTopicActivity,
        validateForwarding: false,
        incrementalSave: (transaction, existing, _, nowTicks) =>
            SaveRemovedSubscriptionIncremental(transaction, existing, subscriptionName, nowTicks, touchTopicActivity));

    internal TopicMutationResult TryAddRule(string topicName, string subscriptionName, RuleConfiguration rule) =>
        MutateAdminTopic(topicName, configuration => ChangeSubscription(configuration, subscriptionName, subscription =>
        {
            if (subscription.Rules.Any(existing =>
                string.Equals(existing.Name, rule.Name, StringComparison.OrdinalIgnoreCase)))
            {
                return (TopicMutationResult.AlreadyExists, null);
            }

            IReadOnlyList<RuleConfiguration> existingRules = subscription.Rules;
            if (existingRules.Count == 0 && subscription.CreateDefaultRuleWhenEmpty &&
                !rule.Name.Equals(Broker.Routing.Rule.DefaultName, StringComparison.OrdinalIgnoreCase))
            {
                // The implicit match-all rule becomes an explicit $Default rule so adding a
                // custom rule behaves like Azure until the caller removes $Default.
                existingRules =
                [
                    new RuleConfiguration(
                        Broker.Routing.Rule.DefaultName,
                        new SqlRuleFilter("1=1"),
                        null)
                ];
            }

            return (TopicMutationResult.Success, subscription with { Rules = [.. existingRules, rule] });
        }),
        touchedSubscription: subscriptionName,
        validateForwarding: false,
        updateForwardingLinks: false,
        incrementalSave: (transaction, existing, updated, nowTicks) =>
            SaveAddedRuleIncremental(transaction, existing, updated, subscriptionName, rule, nowTicks));

    internal TopicMutationResult TryUpdateRule(string topicName, string subscriptionName, RuleConfiguration rule) =>
        MutateAdminTopic(topicName, configuration => ChangeSubscription(configuration, subscriptionName, subscription =>
        {
            var index = IndexOf(subscription.Rules, rule.Name, item => item.Name);
            return index < 0
                ? (TopicMutationResult.NotFound, null)
                : (TopicMutationResult.Success, subscription with
                {
                    Rules = Replace(subscription.Rules, index, rule)
                });
        }),
        touchedSubscription: subscriptionName,
        validateForwarding: false,
        updateForwardingLinks: false,
        incrementalSave: (transaction, _, updated, nowTicks) =>
            SaveUpdatedRuleIncremental(transaction, updated, subscriptionName, rule, nowTicks));

    internal TopicMutationResult TryRemoveRule(string topicName, string subscriptionName, string ruleName) =>
        MutateAdminTopic(topicName, configuration => ChangeSubscription(configuration, subscriptionName, subscription =>
        {
            if (subscription.Rules.Count == 0 && subscription.CreateDefaultRuleWhenEmpty &&
                ruleName.Equals(Broker.Routing.Rule.DefaultName, StringComparison.OrdinalIgnoreCase))
            {
                return (TopicMutationResult.Success, subscription with { CreateDefaultRuleWhenEmpty = false });
            }

            var rules = subscription.Rules.Where(rule =>
                !string.Equals(rule.Name, ruleName, StringComparison.OrdinalIgnoreCase)).ToArray();
            if (rules.Length == subscription.Rules.Count)
            {
                return (TopicMutationResult.NotFound, null);
            }

            return (TopicMutationResult.Success, subscription with
            {
                Rules = rules,
                CreateDefaultRuleWhenEmpty = rules.Length == 0 ? false : subscription.CreateDefaultRuleWhenEmpty
            });
        }),
        touchedSubscription: subscriptionName,
        validateForwarding: false,
        updateForwardingLinks: false,
        incrementalSave: (transaction, existing, updated, nowTicks) =>
            SaveRemovedRuleIncremental(transaction, existing, updated, subscriptionName, ruleName, nowTicks));

    internal TopicMutationResult TryAddTopic(TopicMetadata topic) => TryAddTopic(topic, validateForwarding: true);

    private TopicMutationResult TryAddTopic(TopicMetadata topic, bool validateForwarding)
    {
        lock (_gate)
            lock (QueueSync)
            {
                if (_topics.ContainsKey(topic.Name) || _forwardingBySource.ContainsKey(topic.Name))
                {
                    return TopicMutationResult.AlreadyExists;
                }

                var links = ReadSubscriptionForwardLinks(topic);
                if (validateForwarding)
                {
                    ValidateEntityForwardingUpdate(topic.Name, links);
                }

                TopicAdded?.Invoke(topic);
                try
                {
                    var persist = !topic.IsConfigurationOwned || HasAnyDivergence(topic.Name);
                    if (persist)
                    {
                        using var scope = BeginMetadataTransaction();
                        if (scope.Transaction is { } transaction)
                        {
                            SaveTopology(transaction, topic, Clock.GetUtcNow().UtcTicks, touchTopicActivity: true);
                            scope.Commit();
                        }
                    }
                }
                catch
                {
                    TopicRemoved?.Invoke(topic.Name);
                    throw;
                }

                _topics.Add(topic.Name, topic);
                SetForwardingEntry(topic.Name, isTopic: true, links);
                return TopicMutationResult.Success;
            }
    }

    internal TopicMutationResult TryUpdateTopic(TopicMetadata topic) =>
        MutateAdminTopic(topic.Name, configuration =>
        {
            if ((configuration.Properties.EnablePartitioning ?? false) !=
                (topic.Configuration.Properties.EnablePartitioning ?? false))
            {
                throw new InvalidOperationException("EnablePartitioning cannot be changed after the entity is created.");
            }

            return (TopicMutationResult.Success, configuration with { Properties = topic.Configuration.Properties });
        },
        descriptionXml: topic.DescriptionXml,
        validateForwarding: false,
        updateForwardingLinks: false,
        incrementalSave: (transaction, _, updated, nowTicks) =>
            SaveUpdatedTopicIncremental(transaction, updated, nowTicks));

    internal TopicMutationResult TryRemoveTopic(string name) =>
        RemoveTopicCore(name, configurationRemoval: false);

    private TopicMutationResult RemoveTopicCore(string name, bool configurationRemoval)
    {
        lock (_gate)
            lock (QueueSync)
            {
                if (!_topics.TryGetValue(name, out var existing))
                {
                    return TopicMutationResult.NotFound;
                }

                if (existing.IsConfigurationOwned && !configurationRemoval && !AllowConfigurationEdits)
                {
                    return TopicMutationResult.ConfigurationOwned;
                }

                var recordDivergence = !configurationRemoval && existing.IsConfigurationOwned;
                RejectInboundForwarding(name, "Topic");
                DivergenceKey[] divergence = recordDivergence ? [TopicDivergence(name)] : [];

                bool DeleteMetadata()
                {
                    using var scope = BeginMetadataTransaction();
                    if (scope.Transaction is { } transaction)
                    {
                        DeleteTopology(transaction, existing);
                        ClearDivergenceForTopic(transaction, name);
                        SaveDivergence(transaction, divergence);
                        scope.Commit();
                    }

                    return true;
                }

                var removed = RemoveLiveTopic is { } remove
                    ? remove(name, DeleteMetadata)
                    : DeleteMetadata();
                if (!removed)
                {
                    return TopicMutationResult.NotFound;
                }

                _topics.Remove(name);
                RemoveForwardingEntry(name);
                _versions.Remove(name);
                if (recordDivergence)
                {
                    ClearDivergenceForTopic(transaction: null, name);
                    AddDivergenceInMemory(TopicDivergence(name));
                }

                TopicRemoved?.Invoke(name);

                return TopicMutationResult.Success;
            }
    }

    public bool TryUpdate(QueueMetadata queue) => UpdateQueue(queue, validateForwarding: true);

    internal bool UpdateQueue(QueueMetadata queue, bool validateForwarding)
    {
        lock (_gate)
        lock (QueueSync)
        {
            if (Get(queue.Name) is not { } existing)
            {
                return false;
            }

            if (QueueMetadataOptionsMapper.IsPartitioned(existing.DescriptionXml) !=
                QueueMetadataOptionsMapper.IsPartitioned(queue.DescriptionXml))
            {
                throw new InvalidOperationException("EnablePartitioning cannot be changed after the entity is created.");
            }

            var links = ReadQueueForwardLinks(queue);
            if (validateForwarding)
            {
                ValidateEntityForwardingUpdate(queue.Name, links);
            }
            var now = Clock.GetUtcNow();
            using (EnterWriteGate())
            {
                using var command = _connection.CreateCommand();
                command.CommandText = """
                    UPDATE queue_metadata SET name = $name, description_xml = $description,
                        last_activity_at = MAX(COALESCE(last_activity_at, 0), $activity)
                    WHERE normalized_name = $key;
                    """;
                AddParameters(command, queue);
                command.Parameters.AddWithValue("$activity", now.UtcTicks);
                if (command.ExecuteNonQuery() == 0)
                {
                    return false;
                }
            }

            SetForwardingEntry(queue.Name, isTopic: false, links);
            _versions.Remove(queue.Name);
            Updated?.Invoke(queue);
            EntityTouched?.Invoke(queue.Name, null, now);
            return true;
        }
    }

    public bool TryRemove(string name)
    {
        lock (_gate)
            lock (QueueSync)
            {
                if (!_forwardingBySource.TryGetValue(name, out var existing) || existing.IsTopic)
                {
                    return false;
                }

                RejectInboundForwarding(name, "Queue");
                var removed = RemoveLiveQueue is { } remove
                    ? remove(name, DeleteMetadataAndMessages)
                    : DeleteMetadataAndMessages();
                if (removed)
                {
                    Removed?.Invoke(name);
                }

                return removed;
            }

        bool DeleteMetadataAndMessages()
        {
            using (var scope = BeginWriteTransaction())
            {
                var transaction = scope.Transaction!;
                using var command = _connection.CreateCommand();
                command.Transaction = transaction;
                command.CommandText = "DELETE FROM queue_metadata WHERE normalized_name = $key;";
                var key = Normalize(name);
                command.Parameters.AddWithValue("$key", key);
                if (command.ExecuteNonQuery() == 0)
                {
                    return false;
                }

                if (DatabasePath is not null)
                {
                    Broker.SqliteQueueStore.DeleteAll(transaction, key, key + "/$DEADLETTERQUEUE");
                }

                scope.Commit();
            }

            RemoveForwardingEntry(name);
            _versions.Remove(name);
            return true;
        }
    }

    public void Dispose()
    {
        lock (_gate)
        {
            using var lease = _writerLease;
            _connection.Dispose();
            _writeGate?.Dispose();
        }
    }

    private static string Normalize(string name) => name.ToUpperInvariant();

    internal static bool IsValidEntityName(string name) =>
        !string.IsNullOrWhiteSpace(name) &&
        !name.StartsWith('$') &&
        !name.Equals("health", StringComparison.OrdinalIgnoreCase) &&
        !name.AsSpan().ContainsAny(InvalidEntityNameCharacters);

    private static SearchValues<char> CreateInvalidEntityNameCharacters()
    {
        var characters = new List<char>();
        for (int value = char.MinValue; value <= char.MaxValue; value++)
        {
            char character = (char)value;
            if (character is '/' or '\\' || char.IsWhiteSpace(character) || char.IsControl(character))
            {
                characters.Add(character);
            }
        }

        return SearchValues.Create(characters.ToArray());
    }

    [System.Diagnostics.CodeAnalysis.SuppressMessage("Usage", "CA2208",
        Justification = "Both callers validate their config argument and report that parameter to the caller.")]
    private static void ValidateQueueName(string name, HashSet<string> names)
    {
        if (!IsValidEntityName(name))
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
        if (properties.Status != MessagingStatus.Active)
        {
            elements.Add(new XElement(ServiceBusNamespace + "Status", properties.Status));
        }

        AddBoolean(elements, "RequiresDuplicateDetection", properties.RequiresDuplicateDetection);
        AddBoolean(elements, "RequiresSession", properties.RequiresSession);
        AddBoolean(elements, "EnablePartitioning", properties.EnablePartitioning);
        AddDuration(elements, "DefaultMessageTimeToLive", properties.DefaultMessageTimeToLive);
        AddBoolean(elements, "DeadLetteringOnMessageExpiration", properties.DeadLetteringOnMessageExpiration);
        AddDuration(elements, "DuplicateDetectionHistoryTimeWindow", properties.DuplicateDetectionHistoryTimeWindow);
        AddDuration(elements, "AutoDeleteOnIdle", properties.AutoDeleteOnIdle);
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

    private void LoadAdminTopics()
    {
        var storedTopics = new List<(string Name, string Description)>();
        using (var command = _connection.CreateCommand())
        {
            command.CommandText = "SELECT name, description_xml FROM admin_topic_metadata ORDER BY normalized_name;";
            using var reader = command.ExecuteReader();
            while (reader.Read())
            {
                storedTopics.Add((reader.GetString(0), reader.GetString(1)));
            }
        }

        foreach (var (name, description) in storedTopics)
        {
            var topic = TopicMetadataOptionsMapper.FromDescription(name, XElement.Parse(description));
            topic = topic with
            {
                IsConfigurationOwned = HasAnyDivergence(name),
                Configuration = topic.Configuration with
                {
                    Subscriptions = LoadAdminSubscriptions(Normalize(name))
                }
            };
            _topics.Add(name, topic);
        }
    }

    private IReadOnlyList<SubscriptionConfiguration> LoadAdminSubscriptions(string topicKey)
    {
        var stored = new List<(string Name, string Description, bool CreateDefaultRuleWhenEmpty)>();
        using (var command = _connection.CreateCommand())
        {
            command.CommandText = """
                SELECT name, description_xml, create_default_rule_when_empty
                FROM admin_subscription_metadata WHERE topic_key = $topic ORDER BY ordinal;
                """;
            command.Parameters.AddWithValue("$topic", topicKey);
            using var reader = command.ExecuteReader();
            while (reader.Read())
            {
                stored.Add((reader.GetString(0), reader.GetString(1), reader.GetInt64(2) != 0));
            }
        }

        return [.. stored.Select(subscription =>
        {
            var parsed = SubscriptionRuleXmlParser.ParseSubscription(subscription.Name, subscription.Description, SqlOptions);
            return parsed with
            {
                Rules = LoadAdminRules(topicKey, Normalize(subscription.Name)),
                CreateDefaultRuleWhenEmpty = subscription.CreateDefaultRuleWhenEmpty
            };
        })];
    }

    private IReadOnlyList<RuleConfiguration> LoadAdminRules(string topicKey, string subscriptionKey)
    {
        var stored = new List<string>();
        using (var command = _connection.CreateCommand())
        {
            command.CommandText = """
                SELECT description_xml FROM admin_rule_metadata
                WHERE topic_key = $topic AND subscription_key = $subscription
                ORDER BY ordinal;
                """;
            command.Parameters.AddWithValue("$topic", topicKey);
            command.Parameters.AddWithValue("$subscription", subscriptionKey);
            using var reader = command.ExecuteReader();
            while (reader.Read())
            {
                stored.Add(reader.GetString(0));
            }
        }

        return [.. stored.Select(description => SubscriptionRuleXmlParser.ParseRule(description, SqlOptions))];
    }

    private Broker.SqliteWriteGate.Scope EnterWriteGate() => Broker.SqliteWriteGate.Enter(_writeGate);

    private MetadataTransaction BeginMetadataTransaction() =>
        new(_writeGate, _connection, beginTransaction: DatabasePath is not null);

    private MetadataTransaction BeginWriteTransaction() =>
        new(_writeGate, _connection, beginTransaction: true);

    private readonly ref struct MetadataTransaction
    {
        private readonly Broker.SqliteWriteGate.Scope _writeScope;
        internal SqliteTransaction? Transaction { get; }

        internal MetadataTransaction(Broker.SqliteWriteGate.Lease? writeGate, SqliteConnection connection, bool beginTransaction)
        {
            _writeScope = Broker.SqliteWriteGate.Enter(writeGate);
            if (beginTransaction)
            {
                try
                {
                    Transaction = connection.BeginTransaction();
                }
                catch
                {
                    _writeScope.Dispose();
                    throw;
                }
            }
        }

        internal void Commit() => Transaction?.Commit();

        public void Dispose()
        {
            try
            {
                Transaction?.Dispose();
            }
            finally
            {
                _writeScope.Dispose();
            }
        }
    }

    private static void SaveTopology(
        SqliteTransaction transaction,
        TopicMetadata topic,
        long nowTicks,
        bool touchTopicActivity = true,
        string? touchedSubscription = null)
    {
        var topicKey = Normalize(topic.Name);
        var existingSubscriptionActivity = new Dictionary<string, long?>(StringComparer.Ordinal);
        using (var readSubActivity = transaction.Connection!.CreateCommand())
        {
            readSubActivity.Transaction = transaction;
            readSubActivity.CommandText = """
                SELECT normalized_name, last_activity_at
                FROM admin_subscription_metadata WHERE topic_key = $topic;
                """;
            readSubActivity.Parameters.AddWithValue("$topic", topicKey);
            using var reader = readSubActivity.ExecuteReader();
            while (reader.Read())
            {
                existingSubscriptionActivity[reader.GetString(0)] = reader.IsDBNull(1) ? null : reader.GetInt64(1);
            }
        }

        using (var saveTopic = transaction.Connection!.CreateCommand())
        {
            saveTopic.Transaction = transaction;
            saveTopic.CommandText = touchTopicActivity
                ? """
                    INSERT INTO admin_topic_metadata (normalized_name, name, description_xml, last_activity_at)
                    VALUES ($key, $name, $description, $activity)
                    ON CONFLICT(normalized_name) DO UPDATE SET
                        name = excluded.name,
                        description_xml = excluded.description_xml,
                        last_activity_at = MAX(COALESCE(last_activity_at, 0), excluded.last_activity_at);
                    """
                : """
                    INSERT INTO admin_topic_metadata (normalized_name, name, description_xml, last_activity_at)
                    VALUES ($key, $name, $description, $activity)
                    ON CONFLICT(normalized_name) DO UPDATE SET
                        name = excluded.name,
                        description_xml = excluded.description_xml;
                    """;
            saveTopic.Parameters.AddWithValue("$key", topicKey);
            saveTopic.Parameters.AddWithValue("$name", topic.Name);
            saveTopic.Parameters.AddWithValue("$description", topic.DescriptionXml);
            saveTopic.Parameters.AddWithValue("$activity", nowTicks);
            saveTopic.ExecuteNonQuery();
        }

        using (var clearChildren = transaction.Connection!.CreateCommand())
        {
            clearChildren.Transaction = transaction;
            clearChildren.CommandText = """
                DELETE FROM admin_rule_metadata WHERE topic_key = $topic;
                DELETE FROM admin_subscription_metadata WHERE topic_key = $topic;
                """;
            clearChildren.Parameters.AddWithValue("$topic", topicKey);
            clearChildren.ExecuteNonQuery();
        }

        var touchedKey = touchedSubscription is null ? null : Normalize(touchedSubscription);
        for (var subscriptionIndex = 0; subscriptionIndex < topic.Configuration.Subscriptions.Count; subscriptionIndex++)
        {
            var subscription = topic.Configuration.Subscriptions[subscriptionIndex];
            var subscriptionKey = Normalize(subscription.Name);
            long activityTicks;
            if (touchedKey is not null && string.Equals(subscriptionKey, touchedKey, StringComparison.Ordinal))
            {
                activityTicks = Math.Max(nowTicks, existingSubscriptionActivity.GetValueOrDefault(subscriptionKey) ?? 0);
            }
            else if (existingSubscriptionActivity.TryGetValue(subscriptionKey, out var existing) && existing.HasValue)
            {
                activityTicks = existing.Value;
            }
            else
            {
                activityTicks = nowTicks;
            }

            using (var saveSubscription = transaction.Connection!.CreateCommand())
            {
                saveSubscription.Transaction = transaction;
                saveSubscription.CommandText = """
                    INSERT INTO admin_subscription_metadata (
                        topic_key, normalized_name, name, description_xml, create_default_rule_when_empty, ordinal, last_activity_at)
                    VALUES ($topic, $key, $name, $description, $default, $ordinal, $activity);
                    """;
                saveSubscription.Parameters.AddWithValue("$topic", topicKey);
                saveSubscription.Parameters.AddWithValue("$key", subscriptionKey);
                saveSubscription.Parameters.AddWithValue("$name", subscription.Name);
                saveSubscription.Parameters.AddWithValue("$description", SubscriptionRuleAdministration.SerializeSubscription(subscription));
                saveSubscription.Parameters.AddWithValue("$default", subscription.CreateDefaultRuleWhenEmpty ? 1 : 0);
                saveSubscription.Parameters.AddWithValue("$ordinal", subscriptionIndex);
                saveSubscription.Parameters.AddWithValue("$activity", activityTicks);
                saveSubscription.ExecuteNonQuery();
            }

            for (var ruleIndex = 0; ruleIndex < subscription.Rules.Count; ruleIndex++)
            {
                var rule = subscription.Rules[ruleIndex];
                using var saveRule = transaction.Connection!.CreateCommand();
                saveRule.Transaction = transaction;
                saveRule.CommandText = """
                    INSERT INTO admin_rule_metadata (
                        topic_key, subscription_key, normalized_name, name, description_xml, ordinal)
                    VALUES ($topic, $subscription, $key, $name, $description, $ordinal);
                    """;
                saveRule.Parameters.AddWithValue("$topic", topicKey);
                saveRule.Parameters.AddWithValue("$subscription", subscriptionKey);
                saveRule.Parameters.AddWithValue("$key", Normalize(rule.Name));
                saveRule.Parameters.AddWithValue("$name", rule.Name);
                saveRule.Parameters.AddWithValue("$description", SubscriptionRuleAdministration.SerializeRule(rule));
                saveRule.Parameters.AddWithValue("$ordinal", ruleIndex);
                saveRule.ExecuteNonQuery();
            }
        }
    }

    private static void DeleteTopology(SqliteTransaction transaction, TopicMetadata topic)
    {
        var key = Normalize(topic.Name);
        var scheduledKey = key + "/$SCHEDULED";
        Broker.SqliteQueueStore.DeleteAll(transaction, scheduledKey, scheduledKey + "/$DEADLETTERQUEUE");
        foreach (var subscription in topic.Configuration.Subscriptions)
        {
            DeleteSubscriptionQueueRows(transaction, topic.Name, subscription.Name);
        }

        using var command = transaction.Connection!.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = """
            DELETE FROM admin_rule_metadata WHERE topic_key = $topic;
            DELETE FROM admin_subscription_metadata WHERE topic_key = $topic;
            DELETE FROM admin_topic_metadata WHERE normalized_name = $topic;
            """;
        command.Parameters.AddWithValue("$topic", key);
        command.ExecuteNonQuery();
    }

    private static void DeleteSubscriptionQueueRows(SqliteTransaction transaction, string topicName, string subscriptionName)
    {
        var queueKey = Normalize($"{topicName}/Subscriptions/{subscriptionName}");
        Broker.SqliteQueueStore.DeleteAll(transaction, queueKey, queueKey + "/$DEADLETTERQUEUE");
    }

    private static void DeleteChangedSubscriptionRows(
        SqliteTransaction transaction,
        TopicMetadata existing,
        TopicMetadata updated)
    {
        var before = existing.Configuration.Subscriptions
            .Select(subscription => subscription.Name)
            .ToHashSet(StringComparer.OrdinalIgnoreCase);
        var after = updated.Configuration.Subscriptions
            .Select(subscription => subscription.Name)
            .ToHashSet(StringComparer.OrdinalIgnoreCase);
        foreach (var name in before.Where(name => !after.Contains(name))
            .Concat(after.Where(name => !before.Contains(name))))
        {
            DeleteSubscriptionQueueRows(transaction, existing.Name, name);
        }
    }

    private TopicMutationResult MutateAdminTopic(
        string topicName,
        Func<TopicConfiguration, (TopicMutationResult Result, TopicConfiguration? Configuration)> change,
        string? descriptionXml = null,
        bool touchTopicActivity = true,
        string? touchedSubscription = null,
        bool configurationApply = false,
        bool validateForwarding = true,
        bool updateForwardingLinks = true,
        Func<SqliteTransaction, TopicMetadata, TopicMetadata, long, bool>? incrementalSave = null)
    {
        lock (_gate)
            lock (QueueSync)
            {
                if (!_topics.TryGetValue(topicName, out var existing))
                {
                    return TopicMutationResult.NotFound;
                }

                if (existing.IsConfigurationOwned && !configurationApply && !AllowConfigurationEdits)
                {
                    return TopicMutationResult.ConfigurationOwned;
                }

                var (result, configuration) = change(existing.Configuration);
                if (result != TopicMutationResult.Success)
                {
                    return result;
                }

                var updated = existing with
                {
                    Configuration = configuration!,
                    DescriptionXml = descriptionXml ?? existing.DescriptionXml
                };
                List<ForwardingLink>? links = updateForwardingLinks || validateForwarding || configurationApply
                    ? ReadSubscriptionForwardLinks(updated)
                    : null;
                if (!configurationApply && validateForwarding)
                {
                    ValidateEntityForwardingUpdate(updated.Name, links!);
                }

                var divergence = !configurationApply && existing.IsConfigurationOwned
                    ? ComputeDivergence(existing, updated)
                    : [];
                var alreadyMaterialized = !existing.IsConfigurationOwned || HasAnyDivergence(topicName);
                var persist = alreadyMaterialized || divergence.Count > 0;
                var now = Clock.GetUtcNow();

                if (UpdateLiveTopic is { } update)
                {
                    update(updated, Commit);
                }
                else
                {
                    Commit();
                }

                foreach (DivergenceKey key in divergence)
                {
                    AddDivergenceInMemory(key);
                }

                _topics[topicName] = updated;
                if (links is not null)
                {
                    SetForwardingEntry(updated.Name, isTopic: true, links);
                }
                // A topic delete also deletes its children, and topic TTL can affect every subscription.
                _versions.Remove(topicName);
                if (touchTopicActivity)
                {
                    EntityTouched?.Invoke(topicName, null, now);
                }

                if (touchedSubscription is not null)
                {
                    EntityTouched?.Invoke(topicName, touchedSubscription, now);
                }

                return TopicMutationResult.Success;

                void Commit()
                {
                    if (!persist)
                    {
                        return;
                    }

                    using var scope = BeginMetadataTransaction();
                    if (scope.Transaction is { } transaction)
                    {
                        if (!alreadyMaterialized ||
                            incrementalSave is null ||
                            !incrementalSave(transaction, existing, updated, now.UtcTicks))
                        {
                            SaveTopology(transaction, updated, now.UtcTicks, touchTopicActivity, touchedSubscription);
                            DeleteChangedSubscriptionRows(transaction, existing, updated);
                        }

                        SaveDivergence(transaction, divergence);
                        scope.Commit();
                    }
                }
            }
    }

    private static bool TouchAdminTopicActivity(SqliteTransaction transaction, string topicKey, long nowTicks)
    {
        using var command = transaction.Connection!.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = """
            UPDATE admin_topic_metadata
            SET last_activity_at = MAX(COALESCE(last_activity_at, 0), $activity)
            WHERE normalized_name = $key;
            """;
        command.Parameters.AddWithValue("$key", topicKey);
        command.Parameters.AddWithValue("$activity", nowTicks);
        return command.ExecuteNonQuery() > 0;
    }

    private static bool TouchAdminSubscriptionActivity(
        SqliteTransaction transaction,
        string topicKey,
        string subscriptionKey,
        long nowTicks)
    {
        using var command = transaction.Connection!.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = """
            UPDATE admin_subscription_metadata
            SET last_activity_at = MAX(COALESCE(last_activity_at, 0), $activity)
            WHERE topic_key = $topic AND normalized_name = $key;
            """;
        command.Parameters.AddWithValue("$topic", topicKey);
        command.Parameters.AddWithValue("$key", subscriptionKey);
        command.Parameters.AddWithValue("$activity", nowTicks);
        return command.ExecuteNonQuery() > 0;
    }

    private static bool UpdateAdminSubscriptionMetadata(
        SqliteTransaction transaction,
        string topicKey,
        SubscriptionConfiguration subscription,
        long nowTicks)
    {
        using var command = transaction.Connection!.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = """
            UPDATE admin_subscription_metadata
            SET name = $name,
                description_xml = $description,
                create_default_rule_when_empty = $default,
                last_activity_at = MAX(COALESCE(last_activity_at, 0), $activity)
            WHERE topic_key = $topic AND normalized_name = $key;
            """;
        command.Parameters.AddWithValue("$topic", topicKey);
        command.Parameters.AddWithValue("$key", Normalize(subscription.Name));
        command.Parameters.AddWithValue("$name", subscription.Name);
        command.Parameters.AddWithValue("$description", SubscriptionRuleAdministration.SerializeSubscription(subscription));
        command.Parameters.AddWithValue("$default", subscription.CreateDefaultRuleWhenEmpty ? 1 : 0);
        command.Parameters.AddWithValue("$activity", nowTicks);
        return command.ExecuteNonQuery() > 0;
    }

    private static void InsertAdminSubscription(
        SqliteTransaction transaction,
        string topicKey,
        SubscriptionConfiguration subscription,
        int ordinal,
        long activityTicks)
    {
        using var command = transaction.Connection!.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = """
            INSERT INTO admin_subscription_metadata (
                topic_key, normalized_name, name, description_xml, create_default_rule_when_empty, ordinal, last_activity_at)
            VALUES ($topic, $key, $name, $description, $default, $ordinal, $activity);
            """;
        command.Parameters.AddWithValue("$topic", topicKey);
        command.Parameters.AddWithValue("$key", Normalize(subscription.Name));
        command.Parameters.AddWithValue("$name", subscription.Name);
        command.Parameters.AddWithValue("$description", SubscriptionRuleAdministration.SerializeSubscription(subscription));
        command.Parameters.AddWithValue("$default", subscription.CreateDefaultRuleWhenEmpty ? 1 : 0);
        command.Parameters.AddWithValue("$ordinal", ordinal);
        command.Parameters.AddWithValue("$activity", activityTicks);
        command.ExecuteNonQuery();
    }

    private static void InsertAdminRule(
        SqliteTransaction transaction,
        string topicKey,
        string subscriptionKey,
        RuleConfiguration rule,
        int ordinal)
    {
        using var command = transaction.Connection!.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = """
            INSERT INTO admin_rule_metadata (
                topic_key, subscription_key, normalized_name, name, description_xml, ordinal)
            VALUES ($topic, $subscription, $key, $name, $description, $ordinal);
            """;
        command.Parameters.AddWithValue("$topic", topicKey);
        command.Parameters.AddWithValue("$subscription", subscriptionKey);
        command.Parameters.AddWithValue("$key", Normalize(rule.Name));
        command.Parameters.AddWithValue("$name", rule.Name);
        command.Parameters.AddWithValue("$description", SubscriptionRuleAdministration.SerializeRule(rule));
        command.Parameters.AddWithValue("$ordinal", ordinal);
        command.ExecuteNonQuery();
    }

    private static bool SaveUpdatedTopicIncremental(
        SqliteTransaction transaction,
        TopicMetadata updated,
        long nowTicks)
    {
        using var command = transaction.Connection!.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = """
            UPDATE admin_topic_metadata
            SET name = $name,
                description_xml = $description,
                last_activity_at = MAX(COALESCE(last_activity_at, 0), $activity)
            WHERE normalized_name = $key;
            """;
        command.Parameters.AddWithValue("$key", Normalize(updated.Name));
        command.Parameters.AddWithValue("$name", updated.Name);
        command.Parameters.AddWithValue("$description", updated.DescriptionXml);
        command.Parameters.AddWithValue("$activity", nowTicks);
        return command.ExecuteNonQuery() > 0;
    }

    private static bool SaveAddedSubscriptionIncremental(
        SqliteTransaction transaction,
        TopicMetadata existing,
        TopicMetadata updated,
        SubscriptionConfiguration subscription,
        long nowTicks)
    {
        string topicKey = Normalize(updated.Name);
        if (!TouchAdminTopicActivity(transaction, topicKey, nowTicks))
        {
            return false;
        }

        int ordinal = updated.Configuration.Subscriptions.Count - 1;
        InsertAdminSubscription(transaction, topicKey, subscription, ordinal, nowTicks);
        string subKey = Normalize(subscription.Name);
        for (int i = 0; i < subscription.Rules.Count; i++)
        {
            InsertAdminRule(transaction, topicKey, subKey, subscription.Rules[i], i);
        }

        DeleteSubscriptionQueueRows(transaction, existing.Name, subscription.Name);
        return true;
    }

    private static bool SaveUpdatedSubscriptionIncremental(
        SqliteTransaction transaction,
        TopicMetadata updated,
        string subscriptionName,
        long nowTicks)
    {
        string topicKey = Normalize(updated.Name);
        int index = IndexOf(updated.Configuration.Subscriptions, subscriptionName, item => item.Name);
        if (index < 0 || !TouchAdminTopicActivity(transaction, topicKey, nowTicks))
        {
            return false;
        }

        return UpdateAdminSubscriptionMetadata(transaction, topicKey, updated.Configuration.Subscriptions[index], nowTicks);
    }

    private static bool SaveRemovedSubscriptionIncremental(
        SqliteTransaction transaction,
        TopicMetadata existing,
        string subscriptionName,
        long nowTicks,
        bool touchTopicActivity)
    {
        string topicKey = Normalize(existing.Name);
        int removedIndex = IndexOf(existing.Configuration.Subscriptions, subscriptionName, item => item.Name);
        if (removedIndex < 0)
        {
            return false;
        }

        if (touchTopicActivity && !TouchAdminTopicActivity(transaction, topicKey, nowTicks))
        {
            return false;
        }

        string subKey = Normalize(subscriptionName);
        using (var deleteRules = transaction.Connection!.CreateCommand())
        {
            deleteRules.Transaction = transaction;
            deleteRules.CommandText = "DELETE FROM admin_rule_metadata WHERE topic_key = $topic AND subscription_key = $sub;";
            deleteRules.Parameters.AddWithValue("$topic", topicKey);
            deleteRules.Parameters.AddWithValue("$sub", subKey);
            deleteRules.ExecuteNonQuery();
        }

        int deletedSubs;
        using (var deleteSub = transaction.Connection!.CreateCommand())
        {
            deleteSub.Transaction = transaction;
            deleteSub.CommandText = "DELETE FROM admin_subscription_metadata WHERE topic_key = $topic AND normalized_name = $sub;";
            deleteSub.Parameters.AddWithValue("$topic", topicKey);
            deleteSub.Parameters.AddWithValue("$sub", subKey);
            deletedSubs = deleteSub.ExecuteNonQuery();
        }

        if (deletedSubs == 0)
        {
            return false;
        }

        using (var shiftOrdinals = transaction.Connection!.CreateCommand())
        {
            shiftOrdinals.Transaction = transaction;
            shiftOrdinals.CommandText = """
                UPDATE admin_subscription_metadata
                SET ordinal = ordinal - 1
                WHERE topic_key = $topic AND ordinal > $ordinal;
                """;
            shiftOrdinals.Parameters.AddWithValue("$topic", topicKey);
            shiftOrdinals.Parameters.AddWithValue("$ordinal", removedIndex);
            shiftOrdinals.ExecuteNonQuery();
        }

        DeleteSubscriptionQueueRows(transaction, existing.Name, subscriptionName);
        return true;
    }

    private static bool SaveAddedRuleIncremental(
        SqliteTransaction transaction,
        TopicMetadata existing,
        TopicMetadata updated,
        string subscriptionName,
        RuleConfiguration rule,
        long nowTicks)
    {
        string topicKey = Normalize(updated.Name);
        int subIndex = IndexOf(updated.Configuration.Subscriptions, subscriptionName, item => item.Name);
        if (subIndex < 0 || !TouchAdminTopicActivity(transaction, topicKey, nowTicks))
        {
            return false;
        }

        SubscriptionConfiguration existingSub = existing.Configuration.Subscriptions[subIndex];
        SubscriptionConfiguration updatedSub = updated.Configuration.Subscriptions[subIndex];
        string subKey = Normalize(updatedSub.Name);
        bool materializedDefault = existingSub.Rules.Count == 0 && updatedSub.Rules.Count > 1;
        bool affectsSubXml = materializedDefault ||
            rule.Name.Equals(Broker.Routing.Rule.DefaultName, StringComparison.OrdinalIgnoreCase);

        bool subUpdated = affectsSubXml
            ? UpdateAdminSubscriptionMetadata(transaction, topicKey, updatedSub, nowTicks)
            : TouchAdminSubscriptionActivity(transaction, topicKey, subKey, nowTicks);
        if (!subUpdated)
        {
            return false;
        }

        for (int i = existingSub.Rules.Count; i < updatedSub.Rules.Count; i++)
        {
            InsertAdminRule(transaction, topicKey, subKey, updatedSub.Rules[i], i);
        }

        return true;
    }

    private static bool SaveUpdatedRuleIncremental(
        SqliteTransaction transaction,
        TopicMetadata updated,
        string subscriptionName,
        RuleConfiguration rule,
        long nowTicks)
    {
        string topicKey = Normalize(updated.Name);
        int subIndex = IndexOf(updated.Configuration.Subscriptions, subscriptionName, item => item.Name);
        if (subIndex < 0 || !TouchAdminTopicActivity(transaction, topicKey, nowTicks))
        {
            return false;
        }

        SubscriptionConfiguration updatedSub = updated.Configuration.Subscriptions[subIndex];
        string subKey = Normalize(updatedSub.Name);
        bool affectsSubXml = rule.Name.Equals(Broker.Routing.Rule.DefaultName, StringComparison.OrdinalIgnoreCase);
        bool subUpdated = affectsSubXml
            ? UpdateAdminSubscriptionMetadata(transaction, topicKey, updatedSub, nowTicks)
            : TouchAdminSubscriptionActivity(transaction, topicKey, subKey, nowTicks);
        if (!subUpdated)
        {
            return false;
        }

        using var updateRule = transaction.Connection!.CreateCommand();
        updateRule.Transaction = transaction;
        updateRule.CommandText = """
            UPDATE admin_rule_metadata
            SET name = $name, description_xml = $description
            WHERE topic_key = $topic AND subscription_key = $sub AND normalized_name = $key;
            """;
        updateRule.Parameters.AddWithValue("$topic", topicKey);
        updateRule.Parameters.AddWithValue("$sub", subKey);
        updateRule.Parameters.AddWithValue("$key", Normalize(rule.Name));
        updateRule.Parameters.AddWithValue("$name", rule.Name);
        updateRule.Parameters.AddWithValue("$description", SubscriptionRuleAdministration.SerializeRule(rule));
        return updateRule.ExecuteNonQuery() > 0;
    }

    private static bool SaveRemovedRuleIncremental(
        SqliteTransaction transaction,
        TopicMetadata existing,
        TopicMetadata updated,
        string subscriptionName,
        string ruleName,
        long nowTicks)
    {
        string topicKey = Normalize(updated.Name);
        int subIndex = IndexOf(updated.Configuration.Subscriptions, subscriptionName, item => item.Name);
        if (subIndex < 0 || !TouchAdminTopicActivity(transaction, topicKey, nowTicks))
        {
            return false;
        }

        SubscriptionConfiguration existingSub = existing.Configuration.Subscriptions[subIndex];
        SubscriptionConfiguration updatedSub = updated.Configuration.Subscriptions[subIndex];
        string subKey = Normalize(updatedSub.Name);
        bool affectsSubXml = existingSub.CreateDefaultRuleWhenEmpty != updatedSub.CreateDefaultRuleWhenEmpty ||
            ruleName.Equals(Broker.Routing.Rule.DefaultName, StringComparison.OrdinalIgnoreCase);
        bool subUpdated = affectsSubXml
            ? UpdateAdminSubscriptionMetadata(transaction, topicKey, updatedSub, nowTicks)
            : TouchAdminSubscriptionActivity(transaction, topicKey, subKey, nowTicks);
        if (!subUpdated)
        {
            return false;
        }

        int removedIndex = IndexOf(existingSub.Rules, ruleName, item => item.Name);
        if (removedIndex >= 0)
        {
            using (var deleteRule = transaction.Connection!.CreateCommand())
            {
                deleteRule.Transaction = transaction;
                deleteRule.CommandText = """
                    DELETE FROM admin_rule_metadata
                    WHERE topic_key = $topic AND subscription_key = $sub AND normalized_name = $key;
                    """;
                deleteRule.Parameters.AddWithValue("$topic", topicKey);
                deleteRule.Parameters.AddWithValue("$sub", subKey);
                deleteRule.Parameters.AddWithValue("$key", Normalize(ruleName));
                if (deleteRule.ExecuteNonQuery() == 0)
                {
                    return false;
                }
            }

            using var shiftOrdinals = transaction.Connection!.CreateCommand();
            shiftOrdinals.Transaction = transaction;
            shiftOrdinals.CommandText = """
                UPDATE admin_rule_metadata
                SET ordinal = ordinal - 1
                WHERE topic_key = $topic AND subscription_key = $sub AND ordinal > $ordinal;
                """;
            shiftOrdinals.Parameters.AddWithValue("$topic", topicKey);
            shiftOrdinals.Parameters.AddWithValue("$sub", subKey);
            shiftOrdinals.Parameters.AddWithValue("$ordinal", removedIndex);
            shiftOrdinals.ExecuteNonQuery();
        }

        return true;
    }

    private static void EnsureActivityColumn(SqliteConnection connection, string table)
    {
        using (var pragma = connection.CreateCommand())
        {
            pragma.CommandText = $"PRAGMA table_info({table});";
            using var reader = pragma.ExecuteReader();
            while (reader.Read())
            {
                if (string.Equals(reader.GetString(1), "last_activity_at", StringComparison.OrdinalIgnoreCase))
                {
                    return;
                }
            }
        }

        using var alter = connection.CreateCommand();
        alter.CommandText = $"ALTER TABLE {table} ADD COLUMN last_activity_at INTEGER;";
        alter.ExecuteNonQuery();
    }

    internal DateTimeOffset? GetQueueLastActivity(string name)
    {
        lock (_gate)
        {
            return ReadNullableTimestamp(
                "SELECT last_activity_at FROM queue_metadata WHERE normalized_name = $key;",
                ("$key", Normalize(name)));
        }
    }

    internal DateTimeOffset? GetTopicLastActivity(string name)
    {
        lock (_gate)
        {
            return ReadNullableTimestamp(
                "SELECT last_activity_at FROM admin_topic_metadata WHERE normalized_name = $key;",
                ("$key", Normalize(name)));
        }
    }

    internal DateTimeOffset? GetSubscriptionLastActivity(string topicName, string subscriptionName)
    {
        lock (_gate)
        {
            return ReadNullableTimestamp(
                "SELECT last_activity_at FROM admin_subscription_metadata WHERE topic_key = $topic AND normalized_name = $key;",
                ("$topic", Normalize(topicName)),
                ("$key", Normalize(subscriptionName)));
        }
    }

    private const string QueueActivitySql = """
        UPDATE queue_metadata SET last_activity_at = $activity
        WHERE normalized_name = $key AND (last_activity_at IS NULL OR last_activity_at < $activity);
        """;
    private const string TopicActivitySql = """
        UPDATE admin_topic_metadata SET last_activity_at = $activity
        WHERE normalized_name = $key AND (last_activity_at IS NULL OR last_activity_at < $activity);
        """;
    private const string SubscriptionActivitySql = """
        UPDATE admin_subscription_metadata SET last_activity_at = $activity
        WHERE topic_key = $key AND normalized_name = $subscription
          AND (last_activity_at IS NULL OR last_activity_at < $activity);
        """;

    // Administration takes metadata -> topology -> queue -> store locks. A queue
    // must only use the message transaction here, never acquire the metadata gate.
    internal void ConfigureActivity(Broker.MessageQueue queue, string name, bool topic = false,
        string? subscription = null, TimeSpan? topicIdle = null, bool exempt = false)
    {
        var own = AutoDeleteOnIdlePolicy.IsEnabled(queue.Options.AutoDeleteOnIdle);
        var parent = subscription is not null && AutoDeleteOnIdlePolicy.IsEnabled(topicIdle);
        if (DatabasePath is null || exempt || (!own && !parent))
        {
            queue.ActivityWriter = null;
            return;
        }
        var key = Normalize(name);
        var child = subscription is null ? null : Normalize(subscription);
        var sql = child is null ? (topic ? TopicActivitySql : QueueActivitySql)
            : (own ? SubscriptionActivitySql : "") + (parent ? TopicActivitySql : "");
        queue.ActivityWriter = (transaction, ticks) => ExecuteMonotonicTimestampUpdate(
            transaction.Connection!, transaction, sql, ticks, key, own ? child : null);
    }

    internal void SetQueueLastActivity(string name, DateTimeOffset timestamp)
    {
        lock (_gate)
        {
            using var writeScope = EnterWriteGate();
            ExecuteMonotonicTimestampUpdate(_connection, null, QueueActivitySql, timestamp.UtcTicks, Normalize(name));
        }
    }

    internal void SetTopicLastActivity(string name, DateTimeOffset timestamp)
    {
        lock (_gate)
        {
            using var writeScope = EnterWriteGate();
            ExecuteMonotonicTimestampUpdate(_connection, null, TopicActivitySql, timestamp.UtcTicks, Normalize(name));
        }
    }

    internal void SetSubscriptionLastActivity(string topicName, string subscriptionName, DateTimeOffset timestamp)
    {
        lock (_gate)
        {
            using var writeScope = EnterWriteGate();
            ExecuteMonotonicTimestampUpdate(_connection, null, SubscriptionActivitySql, timestamp.UtcTicks,
                Normalize(topicName), Normalize(subscriptionName));
        }
    }

    internal void FlushActivities(
        IReadOnlyList<(string Name, long Ticks)> queues,
        IReadOnlyList<(string Name, long Ticks)> topics,
        IReadOnlyList<(string TopicName, string SubscriptionName, long Ticks)> subscriptions)
    {
        if (queues.Count == 0 && topics.Count == 0 && subscriptions.Count == 0)
        {
            return;
        }

        lock (_gate)
        {
            using var scope = BeginMetadataTransaction();
            var transaction = scope.Transaction;
            if (queues.Count > 0)
            {
                using var command = _connection.CreateCommand();
                command.Transaction = transaction;
                command.CommandText = QueueActivitySql;
                var keyParam = command.Parameters.Add("$key", SqliteType.Text);
                var activityParam = command.Parameters.Add("$activity", SqliteType.Integer);
                command.Prepare();
                for (var index = 0; index < queues.Count; index++)
                {
                    var (name, ticks) = queues[index];
                    keyParam.Value = Normalize(name);
                    activityParam.Value = ticks;
                    command.ExecuteNonQuery();
                }
            }

            if (topics.Count > 0)
            {
                using var command = _connection.CreateCommand();
                command.Transaction = transaction;
                command.CommandText = TopicActivitySql;
                var keyParam = command.Parameters.Add("$key", SqliteType.Text);
                var activityParam = command.Parameters.Add("$activity", SqliteType.Integer);
                command.Prepare();
                for (var index = 0; index < topics.Count; index++)
                {
                    var (name, ticks) = topics[index];
                    keyParam.Value = Normalize(name);
                    activityParam.Value = ticks;
                    command.ExecuteNonQuery();
                }
            }

            if (subscriptions.Count > 0)
            {
                using var command = _connection.CreateCommand();
                command.Transaction = transaction;
                command.CommandText = SubscriptionActivitySql;
                var keyParam = command.Parameters.Add("$key", SqliteType.Text);
                var subscriptionParam = command.Parameters.Add("$subscription", SqliteType.Text);
                var activityParam = command.Parameters.Add("$activity", SqliteType.Integer);
                command.Prepare();
                for (var index = 0; index < subscriptions.Count; index++)
                {
                    var (topicName, subscriptionName, ticks) = subscriptions[index];
                    keyParam.Value = Normalize(topicName);
                    subscriptionParam.Value = Normalize(subscriptionName);
                    activityParam.Value = ticks;
                    command.ExecuteNonQuery();
                }
            }

            scope.Commit();
        }
    }

    internal void TouchQueue(string name)
    {
        var now = Clock.GetUtcNow();
        SetQueueLastActivity(name, now);
        EntityTouched?.Invoke(name, null, now);
    }

    internal void TouchTopic(string name)
    {
        var now = Clock.GetUtcNow();
        SetTopicLastActivity(name, now);
        EntityTouched?.Invoke(name, null, now);
    }

    internal void TouchSubscription(string topicName, string subscriptionName)
    {
        var now = Clock.GetUtcNow();
        lock (_gate)
        {
            using var scope = BeginMetadataTransaction();
            ExecuteMonotonicTimestampUpdate(_connection, scope.Transaction, SubscriptionActivitySql + TopicActivitySql,
                now.UtcTicks, Normalize(topicName), Normalize(subscriptionName));
            scope.Commit();
        }
        EntityTouched?.Invoke(topicName, subscriptionName, now);
        EntityTouched?.Invoke(topicName, null, now);
    }

    private DateTimeOffset? ReadNullableTimestamp(string sql, params (string Name, string Value)[] parameters)
    {
        using var command = _connection.CreateCommand();
        command.CommandText = sql;
        foreach (var (name, value) in parameters)
        {
            command.Parameters.AddWithValue(name, value);
        }

        var scalar = command.ExecuteScalar();
        return scalar is long ticks ? new DateTimeOffset(ticks, TimeSpan.Zero) : null;
    }

    private static void ExecuteMonotonicTimestampUpdate(SqliteConnection connection, SqliteTransaction? transaction,
        string sql, long ticks, string key, string? subscription = null)
    {
        using var command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = sql;
        command.Parameters.AddWithValue("$activity", ticks);
        command.Parameters.AddWithValue("$key", key);
        if (subscription is not null)
        {
            command.Parameters.AddWithValue("$subscription", subscription);
        }

        command.ExecuteNonQuery();
    }

    private static (TopicMutationResult Result, TopicConfiguration? Configuration) ChangeSubscription(
        TopicConfiguration configuration,
        string name,
        Func<SubscriptionConfiguration, (TopicMutationResult Result, SubscriptionConfiguration? Subscription)> change)
    {
        var index = IndexOf(configuration.Subscriptions, name, item => item.Name);
        if (index < 0)
        {
            return (TopicMutationResult.NotFound, null);
        }

        var (result, subscription) = change(configuration.Subscriptions[index]);
        return result != TopicMutationResult.Success
            ? (result, null)
            : (result, configuration with { Subscriptions = Replace(configuration.Subscriptions, index, subscription!) });
    }

    private static int IndexOf<T>(IReadOnlyList<T> items, string name, Func<T, string> getName)
    {
        for (var index = 0; index < items.Count; index++)
        {
            if (string.Equals(getName(items[index]), name, StringComparison.OrdinalIgnoreCase))
            {
                return index;
            }
        }

        return -1;
    }

    private static IReadOnlyList<T> Replace<T>(IReadOnlyList<T> items, int index, T value) =>
        [.. items.Select((item, itemIndex) => itemIndex == index ? value : item)];
}
