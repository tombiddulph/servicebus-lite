using System.Globalization;
using System.Text.Json;
using System.Xml;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;
using ServiceBusLite.Broker.Routing;
using ServiceBusLite.Native.Routing;

namespace ServiceBusLite.Administration;

public sealed partial class QueueMetadataStore
{
    private const string DivergenceSeparator = "\u001f";

    internal bool AllowConfigurationEdits { get; set; }
    internal Func<string, EntityRuntimeState>? ReadRuntimeState { get; set; }

    internal Func<NativeRouting.ReloadScope>? BeginReload { get; set; }

    private readonly HashSet<string> _divergedTopics = [with(StringComparer.Ordinal)];
    private readonly HashSet<string> _divergedSubscriptions = [with(StringComparer.Ordinal)];
    private readonly HashSet<string> _divergedRules = [with(StringComparer.Ordinal)];
    private readonly Dictionary<string, string> _appliedQueueDescriptions = [with(StringComparer.OrdinalIgnoreCase)];
    private readonly HashSet<string> _appliedTopicNames = [with(StringComparer.OrdinalIgnoreCase)];

    private readonly record struct DivergenceKey(string Kind, string TopicKey, string SubscriptionKey, string RuleKey);

    internal bool IsConfigurationReadOnly(TopicMetadata topic) =>
        topic.IsConfigurationOwned && !AllowConfigurationEdits;

    private static string DivergenceTopicKey(string topic) => Normalize(topic);

    private static string DivergenceSubscriptionKey(string topic, string subscription) =>
        Normalize(topic) + DivergenceSeparator + Normalize(subscription);

    private static string DivergenceRuleKey(string topic, string subscription, string rule) =>
        Normalize(topic) + DivergenceSeparator + Normalize(subscription) + DivergenceSeparator + Normalize(rule);

    private static DivergenceKey TopicDivergence(string topic) =>
        new("topic", DivergenceTopicKey(topic), string.Empty, string.Empty);

    private static DivergenceKey SubscriptionDivergence(string topic, string subscription) =>
        new("subscription", Normalize(topic), Normalize(subscription), string.Empty);

    private static DivergenceKey RuleDivergence(string topic, string subscription, string rule) =>
        new("rule", Normalize(topic), Normalize(subscription), Normalize(rule));

    private bool HasTopicDivergence(string topic) => _divergedTopics.Contains(DivergenceTopicKey(topic));

    private bool HasSubscriptionDivergence(string topic, string subscription) =>
        _divergedSubscriptions.Contains(DivergenceSubscriptionKey(topic, subscription));

    private bool HasRuleDivergence(string topic, string subscription, string rule) =>
        _divergedRules.Contains(DivergenceRuleKey(topic, subscription, rule));

    private bool HasAnyDivergence(string topic)
    {
        var topicKey = Normalize(topic);
        var prefix = topicKey + DivergenceSeparator;
        return _divergedTopics.Contains(topicKey) ||
            _divergedSubscriptions.Any(key => key.StartsWith(prefix, StringComparison.Ordinal)) ||
            _divergedRules.Any(key => key.StartsWith(prefix, StringComparison.Ordinal));
    }

    private void LoadConfigurationDivergence()
    {
        using var command = _connection.CreateCommand();
        command.CommandText = "SELECT kind, topic_key, subscription_key, rule_key FROM config_diverged;";
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            AddDivergenceInMemory(new DivergenceKey(
                reader.GetString(0),
                reader.GetString(1),
                reader.GetString(2),
                reader.GetString(3)));
        }
    }

    private void AddDivergenceInMemory(DivergenceKey key)
    {
        switch (key.Kind)
        {
            case "topic":
                _divergedTopics.Add(key.TopicKey);
                break;
            case "subscription":
                _divergedSubscriptions.Add(key.TopicKey + DivergenceSeparator + key.SubscriptionKey);
                break;
            case "rule":
                _divergedRules.Add(key.TopicKey + DivergenceSeparator + key.SubscriptionKey +
                    DivergenceSeparator + key.RuleKey);
                break;
        }
    }

    private static void SaveDivergence(SqliteTransaction? transaction, IEnumerable<DivergenceKey> keys)
    {
        if (transaction is null)
        {
            return;
        }

        using var command = transaction.Connection!.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = """
            INSERT OR IGNORE INTO config_diverged (kind, topic_key, subscription_key, rule_key)
            VALUES ($kind, $topic, $subscription, $rule);
            """;
        var kind = command.Parameters.Add("$kind", SqliteType.Text);
        var topic = command.Parameters.Add("$topic", SqliteType.Text);
        var subscription = command.Parameters.Add("$subscription", SqliteType.Text);
        var rule = command.Parameters.Add("$rule", SqliteType.Text);
        foreach (DivergenceKey key in keys)
        {
            kind.Value = key.Kind;
            topic.Value = key.TopicKey;
            subscription.Value = key.SubscriptionKey;
            rule.Value = key.RuleKey;
            command.ExecuteNonQuery();
        }
    }

    private void ClearDivergenceForTopic(SqliteTransaction? transaction, string topic)
    {
        var topicKey = Normalize(topic);
        var prefix = topicKey + DivergenceSeparator;
        if (transaction is not null)
        {
            using var command = transaction.Connection!.CreateCommand();
            command.Transaction = transaction;
            command.CommandText = "DELETE FROM config_diverged WHERE topic_key = $topic;";
            command.Parameters.AddWithValue("$topic", topicKey);
            command.ExecuteNonQuery();
        }

        _divergedTopics.Remove(topicKey);
        _divergedSubscriptions.RemoveWhere(key => key.StartsWith(prefix, StringComparison.Ordinal));
        _divergedRules.RemoveWhere(key => key.StartsWith(prefix, StringComparison.Ordinal));
    }

    internal IReadOnlyList<MetadataDivergenceSnapshot> CaptureConfigurationDivergence()
    {
        List<MetadataDivergenceSnapshot> entries = [];
        foreach (string topicKey in _divergedTopics.OrderBy(key => key, StringComparer.Ordinal))
        {
            entries.Add(new MetadataDivergenceSnapshot("topic", topicKey, string.Empty, string.Empty));
        }

        foreach (string key in _divergedSubscriptions.OrderBy(key => key, StringComparer.Ordinal))
        {
            string[] parts = key.Split(DivergenceSeparator);
            entries.Add(new MetadataDivergenceSnapshot("subscription", parts[0], parts[1], string.Empty));
        }

        foreach (string key in _divergedRules.OrderBy(key => key, StringComparer.Ordinal))
        {
            string[] parts = key.Split(DivergenceSeparator);
            entries.Add(new MetadataDivergenceSnapshot("rule", parts[0], parts[1], parts[2]));
        }

        return entries;
    }

    internal IReadOnlyDictionary<string, string> CaptureAppliedQueueDescriptions() =>
        new Dictionary<string, string>(_appliedQueueDescriptions, StringComparer.OrdinalIgnoreCase);

    internal IReadOnlyList<string> CaptureAppliedTopicNames() =>
        [.. _appliedTopicNames.OrderBy(name => name, StringComparer.OrdinalIgnoreCase)];

    internal static void WriteConfigurationDivergence(
        SqliteTransaction transaction,
        IReadOnlyList<MetadataDivergenceSnapshot> divergence)
    {
        using (var clear = transaction.Connection!.CreateCommand())
        {
            clear.Transaction = transaction;
            clear.CommandText = "DELETE FROM config_diverged;";
            clear.ExecuteNonQuery();
        }

        if (divergence.Count == 0)
        {
            return;
        }

        using var insert = transaction.Connection!.CreateCommand();
        insert.Transaction = transaction;
        insert.CommandText = """
            INSERT OR IGNORE INTO config_diverged (kind, topic_key, subscription_key, rule_key)
            VALUES ($kind, $topic, $subscription, $rule);
            """;
        var kind = insert.Parameters.Add("$kind", SqliteType.Text);
        var topic = insert.Parameters.Add("$topic", SqliteType.Text);
        var subscription = insert.Parameters.Add("$subscription", SqliteType.Text);
        var rule = insert.Parameters.Add("$rule", SqliteType.Text);
        foreach (MetadataDivergenceSnapshot entry in divergence)
        {
            kind.Value = entry.Kind;
            topic.Value = entry.TopicKey;
            subscription.Value = entry.SubscriptionKey;
            rule.Value = entry.RuleKey;
            insert.ExecuteNonQuery();
        }
    }

    internal void ApplyConfigurationSnapshot(
        IReadOnlyList<MetadataDivergenceSnapshot> divergence,
        IReadOnlyDictionary<string, string> appliedQueueDescriptions,
        IReadOnlyList<string> appliedTopicNames)
    {
        _divergedTopics.Clear();
        _divergedSubscriptions.Clear();
        _divergedRules.Clear();
        foreach (MetadataDivergenceSnapshot entry in divergence)
        {
            AddDivergenceInMemory(new DivergenceKey(
                entry.Kind, entry.TopicKey, entry.SubscriptionKey, entry.RuleKey));
        }

        _appliedQueueDescriptions.Clear();
        foreach (var pair in appliedQueueDescriptions)
        {
            _appliedQueueDescriptions[pair.Key] = pair.Value;
        }

        _appliedTopicNames.Clear();
        foreach (string name in appliedTopicNames)
        {
            _appliedTopicNames.Add(name);
        }
    }

    private static HashSet<DivergenceKey> ComputeDivergence(TopicMetadata existing, TopicMetadata updated)
    {
        var keys = new HashSet<DivergenceKey>();
        if (existing.Configuration.Properties != updated.Configuration.Properties)
        {
            keys.Add(TopicDivergence(existing.Name));
        }

        var existingSubscriptions = existing.Configuration.Subscriptions
            .ToDictionary(subscription => subscription.Name, StringComparer.OrdinalIgnoreCase);
        var updatedSubscriptions = updated.Configuration.Subscriptions
            .ToDictionary(subscription => subscription.Name, StringComparer.OrdinalIgnoreCase);
        foreach (SubscriptionConfiguration subscription in updated.Configuration.Subscriptions)
        {
            existingSubscriptions.TryGetValue(subscription.Name, out SubscriptionConfiguration? previous);
            if (previous is null ||
                previous.Properties != subscription.Properties ||
                previous.CreateDefaultRuleWhenEmpty != subscription.CreateDefaultRuleWhenEmpty)
            {
                keys.Add(SubscriptionDivergence(existing.Name, subscription.Name));
            }

            IReadOnlyList<RuleConfiguration> previousRules = previous?.Rules ?? [];
            foreach (RuleConfiguration rule in subscription.Rules)
            {
                var current = previousRules.FirstOrDefault(candidate =>
                    candidate.Name.Equals(rule.Name, StringComparison.OrdinalIgnoreCase));
                if (current is null || !RuleEquals(current, rule))
                {
                    keys.Add(RuleDivergence(existing.Name, subscription.Name, rule.Name));
                }
            }

            foreach (RuleConfiguration current in previousRules)
            {
                if (!subscription.Rules.Any(rule => rule.Name.Equals(current.Name, StringComparison.OrdinalIgnoreCase)))
                {
                    keys.Add(RuleDivergence(existing.Name, subscription.Name, current.Name));
                }
            }
        }

        foreach (SubscriptionConfiguration previous in existing.Configuration.Subscriptions)
        {
            if (!updatedSubscriptions.ContainsKey(previous.Name))
            {
                keys.Add(SubscriptionDivergence(existing.Name, previous.Name));
            }
        }

        return keys;
    }

    private (List<QueueMetadata> Queues, List<TopicMetadata> Topics) BuildConfiguredEntities(BrokerConfiguration config)
    {
        ArgumentNullException.ThrowIfNull(config);
        XmlConvert.VerifyXmlChars(config.NamespaceName);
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
        foreach (TopicConfiguration topic in config.Topics)
        {
            if (topic is null)
            {
                throw new ArgumentException("Configuration contains a null topic.", nameof(config));
            }

            ValidateQueueName(topic.Name, names);
            configuredTopics.Add(TopicMetadataOptionsMapper.FromConfiguration(topic));
            var subscriptions = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (SubscriptionConfiguration subscription in topic.Subscriptions)
            {
                ValidateQueueName(subscription.Name, subscriptions);
                // Reject invalid predicates before making any persistent changes.
                SubscriptionRouter.FromConfiguration(subscription, SqlOptions);
            }
        }

        var queues = new List<QueueMetadata>(config.Queues.Count);
        foreach (QueueConfiguration queue in config.Queues)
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

        return (queues, configuredTopics);
    }

    private TopicMetadata MergeConfiguredTopic(
        TopicMetadata existing,
        TopicMetadata desired,
        bool runtimeReload,
        List<string> warnings,
        List<string>? added = null,
        List<string>? updated = null,
        List<string>? removed = null,
        List<string>? retained = null)
    {
        var topicName = desired.Name;
        var topicDiverged = HasTopicDivergence(topicName);
        var properties = topicDiverged ? existing.Configuration.Properties : desired.Configuration.Properties;
        var description = topicDiverged ? existing.DescriptionXml : desired.DescriptionXml;
        var existingSubscriptions = existing.Configuration.Subscriptions;
        var desiredSubscriptions = desired.Configuration.Subscriptions;
        var desiredNames = desiredSubscriptions
            .Select(subscription => subscription.Name)
            .ToHashSet(StringComparer.OrdinalIgnoreCase);
        var mergedSubscriptions = new List<SubscriptionConfiguration>(desiredSubscriptions.Count + 1);

        foreach (SubscriptionConfiguration desiredSubscription in desiredSubscriptions)
        {
            string? existingName = existingSubscriptions.FirstOrDefault(candidate =>
                candidate.Name.Equals(desiredSubscription.Name, StringComparison.OrdinalIgnoreCase))?.Name;
            var existingSubscription = existingName is null
                ? null
                : existingSubscriptions.First(candidate =>
                    candidate.Name.Equals(existingName, StringComparison.OrdinalIgnoreCase));
            var subscriptionDiverged = HasSubscriptionDivergence(topicName, desiredSubscription.Name);
            if (existingSubscription is null)
            {
                if (subscriptionDiverged)
                {
                    retained?.Add($"subscription {topicName}/{desiredSubscription.Name}");
                    continue;
                }

                var rules = MergeRules(topicName, desiredSubscription.Name, [], desiredSubscription.Rules,
                    added, updated, removed, retained);
                mergedSubscriptions.Add(desiredSubscription with { Rules = rules });
                added?.Add($"subscription {topicName}/{desiredSubscription.Name}");
                continue;
            }

            var subscriptionProperties = subscriptionDiverged
                ? existingSubscription.Properties
                : desiredSubscription.Properties;
            var createDefaultRuleWhenEmpty = subscriptionDiverged
                ? existingSubscription.CreateDefaultRuleWhenEmpty
                : desiredSubscription.CreateDefaultRuleWhenEmpty;
            var mergedRules = MergeRules(topicName, desiredSubscription.Name, existingSubscription.Rules,
                desiredSubscription.Rules, added, updated, removed, retained);
            var mergedSubscription = new SubscriptionConfiguration(desiredSubscription.Name, subscriptionProperties,
                mergedRules, createDefaultRuleWhenEmpty);
            if (subscriptionProperties != existingSubscription.Properties ||
                createDefaultRuleWhenEmpty != existingSubscription.CreateDefaultRuleWhenEmpty)
            {
                if (!subscriptionDiverged)
                {
                    updated?.Add($"subscription {topicName}/{desiredSubscription.Name}");
                }
            }

            mergedSubscriptions.Add(mergedSubscription);
        }

        foreach (SubscriptionConfiguration existingSubscription in existingSubscriptions)
        {
            if (desiredNames.Contains(existingSubscription.Name))
            {
                continue;
            }

            if (HasSubscriptionDivergence(topicName, existingSubscription.Name))
            {
                mergedSubscriptions.Add(existingSubscription);
                retained?.Add($"subscription {topicName}/{existingSubscription.Name}");
                continue;
            }

            var runtimePath = $"{topicName}/Subscriptions/{existingSubscription.Name}";
            string[] storageKeys =
            [
                Normalize(runtimePath),
                Normalize(runtimePath) + "/$DEADLETTERQUEUE"
            ];
            if (IsSafeToRemoveEntity(runtimePath, storageKeys))
            {
                removed?.Add($"subscription {topicName}/{existingSubscription.Name}");
                continue;
            }

            mergedSubscriptions.Add(existingSubscription);
            retained?.Add($"subscription {topicName}/{existingSubscription.Name}");
            if (runtimeReload)
            {
                warnings.Add($"Config.json removal of subscription '{topicName}/{existingSubscription.Name}' was skipped because it still holds messages or active links.");
            }
        }

        var configuration = new TopicConfiguration(topicName, properties, mergedSubscriptions);
        return existing with { Configuration = configuration, DescriptionXml = description };
    }

    private List<RuleConfiguration> MergeRules(
        string topicName,
        string subscriptionName,
        IReadOnlyList<RuleConfiguration> existing,
        IReadOnlyList<RuleConfiguration> desired,
        List<string>? added,
        List<string>? updated,
        List<string>? removed,
        List<string>? retained)
    {
        var merged = new List<RuleConfiguration>(desired.Count + existing.Count);
        var desiredNames = desired.Select(rule => rule.Name).ToHashSet(StringComparer.OrdinalIgnoreCase);
        foreach (RuleConfiguration rule in desired)
        {
            var current = existing.FirstOrDefault(candidate =>
                candidate.Name.Equals(rule.Name, StringComparison.OrdinalIgnoreCase));
            var diverged = HasRuleDivergence(topicName, subscriptionName, rule.Name);
            var path = $"rule {topicName}/{subscriptionName}/{rule.Name}";
            if (current is null)
            {
                if (diverged)
                {
                    retained?.Add(path);
                    continue;
                }

                merged.Add(rule);
                added?.Add(path);
                continue;
            }

            if (diverged)
            {
                merged.Add(current);
                retained?.Add(path);
                continue;
            }

            merged.Add(rule);
            if (!RuleEquals(current, rule))
            {
                updated?.Add(path);
            }
        }

        foreach (RuleConfiguration current in existing)
        {
            if (desiredNames.Contains(current.Name))
            {
                continue;
            }

            var path = $"rule {topicName}/{subscriptionName}/{current.Name}";
            if (HasRuleDivergence(topicName, subscriptionName, current.Name))
            {
                merged.Add(current);
                retained?.Add(path);
                continue;
            }

            removed?.Add(path);
        }

        return merged;
    }

    private static bool RuleEquals(RuleConfiguration left, RuleConfiguration right)
    {
        if (!string.Equals(left.Name, right.Name, StringComparison.Ordinal) ||
            !string.Equals(left.ActionExpression, right.ActionExpression, StringComparison.Ordinal))
        {
            return false;
        }

        return (left.Filter, right.Filter) switch
        {
            (SqlRuleFilter sqlLeft, SqlRuleFilter sqlRight) =>
                string.Equals(sqlLeft.Expression, sqlRight.Expression, StringComparison.Ordinal),
            (CorrelationRuleFilter correlationLeft, CorrelationRuleFilter correlationRight) =>
                CorrelationEquals(correlationLeft, correlationRight),
            _ => false
        };
    }

    private static bool CorrelationEquals(CorrelationRuleFilter left, CorrelationRuleFilter right)
    {
        if (!string.Equals(left.CorrelationId, right.CorrelationId, StringComparison.Ordinal) ||
            !string.Equals(left.ContentType, right.ContentType, StringComparison.Ordinal) ||
            !string.Equals(left.Label, right.Label, StringComparison.Ordinal) ||
            !string.Equals(left.MessageId, right.MessageId, StringComparison.Ordinal) ||
            !string.Equals(left.ReplyTo, right.ReplyTo, StringComparison.Ordinal) ||
            !string.Equals(left.ReplyToSessionId, right.ReplyToSessionId, StringComparison.Ordinal) ||
            !string.Equals(left.SessionId, right.SessionId, StringComparison.Ordinal) ||
            !string.Equals(left.To, right.To, StringComparison.Ordinal) ||
            left.Properties.Count != right.Properties.Count)
        {
            return false;
        }

        foreach (KeyValuePair<string, JsonElement> property in left.Properties)
        {
            if (!right.Properties.TryGetValue(property.Key, out JsonElement value) ||
                !JsonElement.DeepEquals(property.Value, value))
            {
                return false;
            }
        }

        return true;
    }

    private static bool ConfigurationEquals(TopicConfiguration left, TopicConfiguration right)
    {
        if (left.Properties != right.Properties || left.Subscriptions.Count != right.Subscriptions.Count)
        {
            return false;
        }

        for (var index = 0; index < left.Subscriptions.Count; index++)
        {
            SubscriptionConfiguration leftSubscription = left.Subscriptions[index];
            SubscriptionConfiguration rightSubscription = right.Subscriptions[index];
            if (!string.Equals(leftSubscription.Name, rightSubscription.Name, StringComparison.Ordinal) ||
                leftSubscription.Properties != rightSubscription.Properties ||
                leftSubscription.CreateDefaultRuleWhenEmpty != rightSubscription.CreateDefaultRuleWhenEmpty ||
                leftSubscription.Rules.Count != rightSubscription.Rules.Count)
            {
                return false;
            }

            for (var ruleIndex = 0; ruleIndex < leftSubscription.Rules.Count; ruleIndex++)
            {
                if (!RuleEquals(leftSubscription.Rules[ruleIndex], rightSubscription.Rules[ruleIndex]))
                {
                    return false;
                }
            }
        }

        return true;
    }

    private bool IsSafeToRemoveEntity(string runtimePath, IReadOnlyList<string> storageKeys,
        SqliteTransaction? transaction = null)
    {
        if (ReadRuntimeState is { } read)
        {
            EntityRuntimeState state = read(runtimePath);
            if (!state.IsEmpty || state.HasActiveLinks)
            {
                return false;
            }
        }

        return DatabasePath is null || !HasPersistedMessages(storageKeys, transaction);
    }

    private bool HasPersistedMessages(IReadOnlyList<string> storageKeys, SqliteTransaction? transaction)
    {
        if (storageKeys.Count == 0)
        {
            return false;
        }

        using var command = (transaction?.Connection ?? _connection).CreateCommand();
        command.Transaction = transaction;
        var names = new string[storageKeys.Count];
        for (var index = 0; index < storageKeys.Count; index++)
        {
            names[index] = "$key" + index.ToString(CultureInfo.InvariantCulture);
            command.Parameters.AddWithValue(names[index], storageKeys[index]);
        }

        command.CommandText =
            $"SELECT EXISTS(SELECT 1 FROM queue_messages WHERE queue_name IN ({string.Join(", ", names)}) LIMIT 1);";
        return command.ExecuteScalar() is long count && count != 0;
    }

    private static string[] QueueStorageKeys(string name)
    {
        var key = Normalize(name);
        return [key, key + "/$DEADLETTERQUEUE"];
    }

    private static string[] TopicStorageKeys(TopicMetadata topic)
    {
        var key = Normalize(topic.Name);
        var scheduled = key + "/$SCHEDULED";
        var keys = new List<string>
        {
            scheduled,
            scheduled + "/$DEADLETTERQUEUE"
        };
        foreach (SubscriptionConfiguration subscription in topic.Configuration.Subscriptions)
        {
            var path = $"{topic.Name}/Subscriptions/{subscription.Name}";
            keys.Add(Normalize(path));
            keys.Add(Normalize(path) + "/$DEADLETTERQUEUE");
        }

        return [.. keys];
    }

    /// <summary>
    /// Reconciles a complete Config.json topology into the live store. All validation is
    /// performed before any mutation, so invalid input leaves the running broker untouched.
    /// </summary>
    public ConfigurationReloadResult ApplyConfiguration(BrokerConfiguration config, Action<string>? warn = null)
    {
        var (desiredQueues, desiredTopics) = BuildConfiguredEntities(config);
        var added = new List<string>();
        var updated = new List<string>();
        var removed = new List<string>();
        var retained = new List<string>();
        var warnings = new List<string>();
        Action? publish = null;

        lock (_gate)
        lock (QueueSync)
        {
            var existingQueues = GetAll().ToList();
            var existingTopics = _topics.Values.ToList();
            var existingQueuesByName = existingQueues.ToDictionary(queue => queue.Name, StringComparer.OrdinalIgnoreCase);
            var existingTopicsByName = existingTopics.ToDictionary(topic => topic.Name, StringComparer.OrdinalIgnoreCase);
            var desiredQueuesByName = desiredQueues.ToDictionary(queue => queue.Name, StringComparer.OrdinalIgnoreCase);
            var desiredTopicsByName = desiredTopics.ToDictionary(topic => topic.Name, StringComparer.OrdinalIgnoreCase);

            foreach (TopicMetadata topic in desiredTopics)
            {
                if (existingQueuesByName.ContainsKey(topic.Name))
                {
                    throw new InvalidOperationException($"Topic '{topic.Name}' conflicts with a persisted queue.");
                }

                if (existingTopicsByName.TryGetValue(topic.Name, out TopicMetadata? existing) &&
                    !existing.IsConfigurationOwned)
                {
                    throw new InvalidOperationException(
                        $"Configured topic '{topic.Name}' conflicts with an admin-created topic.");
                }
            }

            foreach (QueueMetadata queue in desiredQueues)
            {
                if (existingTopicsByName.ContainsKey(queue.Name))
                {
                    throw new InvalidOperationException($"Queue '{queue.Name}' conflicts with a topic.");
                }
            }

            var queueAdds = new List<QueueMetadata>();
            var queueUpdates = new List<QueueMetadata>();
            var queueRemovalCandidates = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (QueueMetadata queue in desiredQueues)
            {
                if (!existingQueuesByName.TryGetValue(queue.Name, out QueueMetadata? existing))
                {
                    queueAdds.Add(queue);
                    added.Add($"queue {queue.Name}");
                    continue;
                }

                if (string.Equals(existing.DescriptionXml, queue.DescriptionXml, StringComparison.Ordinal))
                {
                    continue;
                }

                if (_appliedQueueDescriptions.TryGetValue(existing.Name, out string? lastApplied) &&
                    string.Equals(existing.DescriptionXml, lastApplied, StringComparison.Ordinal))
                {
                    if (QueueMetadataOptionsMapper.IsPartitioned(existing.DescriptionXml) !=
                        QueueMetadataOptionsMapper.IsPartitioned(queue.DescriptionXml))
                    {
                        throw new InvalidOperationException("EnablePartitioning cannot be changed after the entity is created.");
                    }

                    queueUpdates.Add(queue);
                    updated.Add($"queue {queue.Name}");
                }
                else
                {
                    retained.Add($"queue {existing.Name}");
                    warnings.Add($"Config.json change to queue '{existing.Name}' was skipped because the stored queue was edited at runtime.");
                }
            }

            foreach (QueueMetadata existing in existingQueues)
            {
                if (!desiredQueuesByName.ContainsKey(existing.Name) &&
                    _appliedQueueDescriptions.ContainsKey(existing.Name))
                {
                    queueRemovalCandidates.Add(existing.Name);
                }
            }

            // Protect subscription removal decisions made during merge through publication.
            using var reload = BeginReload?.Invoke();
            var topicAdds = new List<TopicMetadata>();
            var topicUpdates = new List<TopicMetadata>();
            var topicRemovalCandidates = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (TopicMetadata desired in desiredTopics)
            {
                if (!existingTopicsByName.TryGetValue(desired.Name, out TopicMetadata? existing))
                {
                    if (HasAnyDivergence(desired.Name))
                    {
                        retained.Add($"topic {desired.Name}");
                        continue;
                    }

                    topicAdds.Add(desired);
                    added.Add($"topic {desired.Name}");
                    foreach (SubscriptionConfiguration subscription in desired.Configuration.Subscriptions)
                    {
                        added.Add($"subscription {desired.Name}/{subscription.Name}");
                        foreach (RuleConfiguration rule in subscription.Rules)
                        {
                            added.Add($"rule {desired.Name}/{subscription.Name}/{rule.Name}");
                        }
                    }

                    continue;
                }

                TopicMetadata merged = MergeConfiguredTopic(existing, desired, runtimeReload: true, warnings,
                    added, updated, removed, retained);
                if ((existing.Configuration.Properties.EnablePartitioning ?? false) !=
                    (merged.Configuration.Properties.EnablePartitioning ?? false))
                {
                    throw new InvalidOperationException("EnablePartitioning cannot be changed after the entity is created.");
                }

                if (!ConfigurationEquals(existing.Configuration, merged.Configuration) ||
                    !string.Equals(existing.DescriptionXml, merged.DescriptionXml, StringComparison.Ordinal))
                {
                    if (existing.Configuration.Properties != merged.Configuration.Properties ||
                        !string.Equals(existing.DescriptionXml, merged.DescriptionXml, StringComparison.Ordinal))
                    {
                        updated.Add($"topic {desired.Name}");
                    }

                    topicUpdates.Add(merged);
                }
            }

            foreach (TopicMetadata existing in existingTopics)
            {
                if (desiredTopicsByName.ContainsKey(existing.Name) || !existing.IsConfigurationOwned)
                {
                    continue;
                }

                if (HasAnyDivergence(existing.Name))
                {
                    retained.Add($"topic {existing.Name}");
                    warnings.Add($"Config.json removal of topic '{existing.Name}' was skipped because it was edited at runtime.");
                    continue;
                }

                topicRemovalCandidates.Add(existing.Name);
            }

            var queueUpdatesByName = queueUpdates.ToDictionary(queue => queue.Name, StringComparer.OrdinalIgnoreCase);
            var topicUpdatesByName = topicUpdates.ToDictionary(topic => topic.Name, StringComparer.OrdinalIgnoreCase);
            var proposedNodes = new Dictionary<string, (string Name, bool IsTopic, IReadOnlyList<ForwardingLink> Links)>(
                existingQueues.Count + queueAdds.Count + existingTopics.Count + topicAdds.Count,
                StringComparer.OrdinalIgnoreCase);
            foreach (QueueMetadata queue in existingQueues)
            {
                if (queueUpdatesByName.TryGetValue(queue.Name, out QueueMetadata? updatedQueue))
                {
                    proposedNodes[updatedQueue.Name] = (updatedQueue.Name, false, ReadQueueForwardLinks(updatedQueue));
                }
                else
                {
                    proposedNodes[queue.Name] = (queue.Name, false, GetCachedQueueForwardLinks(queue));
                }
            }

            foreach (QueueMetadata queue in queueAdds)
            {
                proposedNodes[queue.Name] = (queue.Name, false, ReadQueueForwardLinks(queue));
            }

            foreach (TopicMetadata topic in existingTopics)
            {
                if (topicUpdatesByName.TryGetValue(topic.Name, out TopicMetadata? updatedTopic))
                {
                    proposedNodes[updatedTopic.Name] = (updatedTopic.Name, true, ReadSubscriptionForwardLinks(updatedTopic));
                }
                else
                {
                    proposedNodes[topic.Name] = (topic.Name, true, GetCachedTopicForwardLinks(topic));
                }
            }

            foreach (TopicMetadata topic in topicAdds)
            {
                proposedNodes[topic.Name] = (topic.Name, true, ReadSubscriptionForwardLinks(topic));
            }

            void CheckRemovals(SqliteTransaction? transaction)
            {
                foreach (string name in queueRemovalCandidates.ToArray())
                {
                    if (!IsSafeToRemoveEntity(name, QueueStorageKeys(name), transaction))
                    {
                        queueRemovalCandidates.Remove(name);
                        retained.Add($"queue {name}");
                        warnings.Add($"Config.json removal of queue '{name}' was skipped because it still holds messages or active links.");
                    }
                }

                foreach (string name in topicRemovalCandidates.ToArray())
                {
                    TopicMetadata existing = existingTopicsByName[name];
                    if (!IsSafeToRemoveEntity(name, TopicStorageKeys(existing), transaction))
                    {
                        topicRemovalCandidates.Remove(name);
                        retained.Add($"topic {name}");
                        warnings.Add($"Config.json removal of topic '{name}' was skipped because it still holds messages or active links.");
                    }
                }

                if (queueRemovalCandidates.Count > 0 || topicRemovalCandidates.Count > 0)
                {
                    var worklist = new Queue<string>();
                    foreach (var entry in proposedNodes.Values)
                    {
                        if (entry.Links.Count == 0)
                        {
                            continue;
                        }

                        if (entry.IsTopic
                            ? topicRemovalCandidates.Contains(entry.Name)
                            : queueRemovalCandidates.Contains(entry.Name))
                        {
                            continue;
                        }

                        worklist.Enqueue(entry.Name);
                    }

                    while (worklist.Count > 0)
                    {
                        string sourceName = worklist.Dequeue();
                        var source = proposedNodes[sourceName];
                        for (var index = 0; index < source.Links.Count; index++)
                        {
                            var link = source.Links[index];
                            if (NameEquals(source.Name, link.Target))
                            {
                                continue;
                            }

                            if (queueRemovalCandidates.Remove(link.Target))
                            {
                                string targetName = proposedNodes.TryGetValue(link.Target, out var targetNode)
                                    ? targetNode.Name
                                    : link.Target;
                                retained.Add($"queue {targetName}");
                                warnings.Add($"Config.json removal of queue '{targetName}' was skipped because another entity forwards to it.");
                                if (targetNode.Links is { Count: > 0 })
                                {
                                    worklist.Enqueue(targetName);
                                }
                            }
                            else if (topicRemovalCandidates.Remove(link.Target))
                            {
                                string targetName = proposedNodes.TryGetValue(link.Target, out var targetNode)
                                    ? targetNode.Name
                                    : link.Target;
                                retained.Add($"topic {targetName}");
                                warnings.Add($"Config.json removal of topic '{targetName}' was skipped because another entity forwards to it.");
                                if (targetNode.Links is { Count: > 0 })
                                {
                                    worklist.Enqueue(targetName);
                                }
                            }
                        }
                    }
                }

                var survivingNodes = new List<ForwardingNode>(
                    proposedNodes.Count - queueRemovalCandidates.Count - topicRemovalCandidates.Count);
                foreach (var entry in proposedNodes.Values)
                {
                    if (entry.IsTopic
                        ? topicRemovalCandidates.Contains(entry.Name)
                        : queueRemovalCandidates.Contains(entry.Name))
                    {
                        continue;
                    }

                    survivingNodes.Add(new ForwardingNode(entry.Name, entry.Links));
                }

                ValidateForwardingNodes(survivingNodes);
            }

            CheckRemovals(null);

            foreach (QueueMetadata queue in queueAdds)
            {
                Added?.Invoke(queue);
                reload?.Undo.Add(() => RemoveLiveQueue?.Invoke(queue.Name, static () => true));
            }

            foreach (TopicMetadata topic in topicAdds)
            {
                TopicAdded?.Invoke(topic);
            }

            foreach (QueueMetadata queue in queueUpdates)
            {
                Updated?.Invoke(queue);
            }

            foreach (TopicMetadata topic in topicUpdates)
            {
                UpdateLiveTopic?.Invoke(topic, static () => { });
            }

            var appliedAt = Clock.GetUtcNow();
            void Persist(SqliteTransaction transaction)
            {
                var now = appliedAt.UtcTicks;
                foreach (QueueMetadata queue in queueAdds.Concat(queueUpdates))
                {
                    using var command = transaction.Connection!.CreateCommand();
                    command.Transaction = transaction;
                    command.CommandText = existingQueuesByName.ContainsKey(queue.Name)
                        ? """
                          UPDATE queue_metadata SET name=$name, description_xml=$description,
                              last_activity_at=MAX(COALESCE(last_activity_at, 0), $activity)
                          WHERE normalized_name=$key;
                          """
                        : "INSERT INTO queue_metadata (normalized_name, name, description_xml, last_activity_at) VALUES ($key, $name, $description, $activity);";
                    AddParameters(command, queue);
                    command.Parameters.AddWithValue("$activity", now);
                    if (command.ExecuteNonQuery() != 1)
                    {
                        throw new InvalidOperationException(
                            $"Queue '{queue.Name}' could not be saved during configuration reload."
                        );
                    }
                }

                if (DatabasePath is not null)
                {
                    foreach (var topic in topicUpdates)
                    {
                        if (HasAnyDivergence(topic.Name))
                        {
                            SaveTopology(transaction, topic, now, touchTopicActivity: false);
                        }

                        DeleteChangedSubscriptionRows(transaction, existingTopicsByName[topic.Name], topic);
                    }
                }

                reload?.DrainBacklogs();
                // Evaluate inbound edges only from survivors, including any sources
                // just retained. Never delete through the single-entity admin path.
                CheckRemovals(transaction);
                if (DatabasePath is not null)
                {
                    foreach (string name in topicRemovalCandidates)
                    {
                        DeleteTopology(transaction, existingTopicsByName[name]);
                    }
                }

                foreach (string name in queueRemovalCandidates)
                {
                    using var command = transaction.Connection!.CreateCommand();
                    command.Transaction = transaction;
                    command.CommandText =
                        "DELETE FROM queue_metadata WHERE normalized_name = $key;";
                    var key = Normalize(name);
                    command.Parameters.AddWithValue("$key", key);
                    if (command.ExecuteNonQuery() != 1)
                    {
                        throw new InvalidOperationException(
                            $"Queue '{name}' could not be removed during configuration reload."
                        );
                    }

                    if (DatabasePath is not null)
                    {
                        Broker.SqliteQueueStore.DeleteAll(transaction, key, key + "/$DEADLETTERQUEUE");
                    }
                }
            }

            if (reload?.Storage is { } storage)
            {
                storage.RunInTransaction(Persist);
            }
            else
            {
                using var transaction = _connection.BeginTransaction();
                Persist(transaction);
                transaction.Commit();
            }

            // Only irreversible operations remain. Keep existing generations, locks
            // and subscriptions intact until the shared transaction has committed.
            reload?.Commit();
            foreach (var topic in topicAdds.Concat(topicUpdates))
            {
                _topics[topic.Name] = topic;
                SetForwardingEntry(topic.Name, isTopic: true, proposedNodes[topic.Name].Links);
                _versions.Remove(topic.Name);
            }

            // Publish the persisted timestamp only after commit, before rearming the idle timer.
            foreach (var queue in queueAdds.Concat(queueUpdates))
            {
                SetForwardingEntry(queue.Name, isTopic: false, proposedNodes[queue.Name].Links);
                _versions.Remove(queue.Name);
                EntityTouched?.Invoke(queue.Name, null, appliedAt);
            }

            foreach (string name in topicRemovalCandidates)
            {
                RemoveLiveTopic?.Invoke(name, static () => true);
                _topics.Remove(name);
                RemoveForwardingEntry(name);
                _versions.Remove(name);
                TopicRemoved?.Invoke(name);
                removed.Add($"topic {name}");
            }

            foreach (string name in queueRemovalCandidates)
            {
                RemoveLiveQueue?.Invoke(name, static () => true);
                RemoveForwardingEntry(name);
                _versions.Remove(name);
                Removed?.Invoke(name);
                removed.Add($"queue {name}");
            }

            NamespaceName = config.NamespaceName;
            foreach (string name in queueRemovalCandidates)
            {
                _appliedQueueDescriptions.Remove(name);
            }

            foreach (QueueMetadata queue in desiredQueues)
            {
                _appliedQueueDescriptions[queue.Name] = queue.DescriptionXml;
            }

            _appliedTopicNames.Clear();
            foreach (TopicMetadata topic in desiredTopics)
            {
                _appliedTopicNames.Add(topic.Name);
            }

            if (reload is not null)
            {
                publish = reload.Publish;
            }
        }

        publish?.Invoke();
        foreach (string message in warnings)
        {
            warn?.Invoke(message);
        }

        return new ConfigurationReloadResult(true, added, updated, removed, retained, warnings);
    }
}
