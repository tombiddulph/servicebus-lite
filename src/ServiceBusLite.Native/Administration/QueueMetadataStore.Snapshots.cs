using Microsoft.Data.Sqlite;
using ServiceBusLite.Broker;

namespace ServiceBusLite.Administration;

public sealed partial class QueueMetadataStore
{
    internal MetadataSnapshot CaptureSnapshot()
    {
        lock (_gate)
        {
            var queues = new List<MetadataQueueSnapshot>();
            using (var command = _connection.CreateCommand())
            {
                command.CommandText = """
                    SELECT name, description_xml, last_activity_at
                    FROM queue_metadata ORDER BY normalized_name;
                    """;
                using var reader = command.ExecuteReader();
                while (reader.Read())
                {
                    queues.Add(new MetadataQueueSnapshot(
                        reader.GetString(0),
                        reader.GetString(1),
                        reader.IsDBNull(2) ? null : new DateTimeOffset(reader.GetInt64(2), TimeSpan.Zero)));
                }
            }

            var topics = new List<MetadataTopicSnapshot>();
            foreach (var topic in _topics.Values.OrderBy(item => item.Name, StringComparer.OrdinalIgnoreCase))
            {
                var subscriptionActivity = new Dictionary<string, DateTimeOffset>(StringComparer.OrdinalIgnoreCase);
                foreach (var subscription in topic.Configuration.Subscriptions)
                {
                    if (GetSubscriptionLastActivity(topic.Name, subscription.Name) is { } activity)
                    {
                        subscriptionActivity[subscription.Name] = activity;
                    }
                }

                topics.Add(new MetadataTopicSnapshot(
                    topic.Name,
                    topic.DescriptionXml,
                    topic.Configuration,
                    topic.IsConfigurationOwned,
                    GetTopicLastActivity(topic.Name),
                    subscriptionActivity));
            }

            var duplicates = new List<DuplicateHistoryEntry>();
            if (DatabasePath is not null)
            {
                using var command = _connection.CreateCommand();
                command.CommandText = """
                    SELECT entity_name, message_id, expires_at
                    FROM duplicate_history ORDER BY entity_name, message_id;
                    """;
                using var reader = command.ExecuteReader();
                while (reader.Read())
                {
                    duplicates.Add(new DuplicateHistoryEntry(
                        reader.GetString(0),
                        reader.GetString(1),
                        new DateTimeOffset(reader.GetInt64(2), TimeSpan.Zero)));
                }
            }

            return new MetadataSnapshot(NamespaceName, queues, topics, duplicates,
                CaptureConfigurationDivergence(),
                CaptureAppliedQueueDescriptions(),
                CaptureAppliedTopicNames());
        }
    }

    /// <summary>
    /// Replaces metadata and durable queue tables in one SQLite transaction. The caller
    /// must hold metadata, topology, queue and storage gates so live writers are paused.
    /// </summary>
    internal void RestoreSnapshot(
        MetadataSnapshot metadata,
        IReadOnlyDictionary<string, MessageQueueSnapshot> queueStates)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        ArgumentNullException.ThrowIfNull(queueStates);
        lock (_gate)
        {
            using (var scope = BeginWriteTransaction())
            {
                var transaction = scope.Transaction!;
                try
                {
                    using (var clear = _connection.CreateCommand())
                    {
                        clear.Transaction = transaction;
                        clear.CommandText = """
                            DELETE FROM queue_metadata;
                            DELETE FROM admin_rule_metadata;
                            DELETE FROM admin_subscription_metadata;
                            DELETE FROM admin_topic_metadata;
                            """;
                        clear.ExecuteNonQuery();
                    }

                    WriteConfigurationDivergence(transaction, metadata.Divergence);

                    using (var insertQueue = _connection.CreateCommand())
                    {
                        insertQueue.Transaction = transaction;
                        insertQueue.CommandText = """
                            INSERT INTO queue_metadata (normalized_name, name, description_xml, last_activity_at)
                            VALUES ($key, $name, $description, $activity);
                            """;
                        insertQueue.Parameters.Add("$key", SqliteType.Text);
                        insertQueue.Parameters.Add("$name", SqliteType.Text);
                        insertQueue.Parameters.Add("$description", SqliteType.Text);
                        insertQueue.Parameters.Add("$activity", SqliteType.Integer);
                        foreach (var queue in metadata.Queues)
                        {
                            insertQueue.Parameters["$key"].Value = Normalize(queue.Name);
                            insertQueue.Parameters["$name"].Value = queue.Name;
                            insertQueue.Parameters["$description"].Value = queue.DescriptionXml;
                            insertQueue.Parameters["$activity"].Value =
                                ActivityTicks(queueStates, Normalize(queue.Name), queue.LastActivity);
                            insertQueue.ExecuteNonQuery();
                        }
                    }

                    foreach (var topic in metadata.Topics)
                    {
                        if (topic.IsConfigurationOwned && !HasSnapshotDivergence(metadata.Divergence, topic.Name))
                        {
                            continue;
                        }

                        SaveRestoredTopic(transaction, topic, queueStates);
                    }

                    if (DatabasePath is not null)
                    {
                        RestoreQueueTables(transaction, queueStates, metadata.Duplicates);
                    }

                    scope.Commit();
                }
                catch
                {
                    try
                    {
                        transaction.Rollback();
                    }
                    catch
                    {
                    }

                    throw;
                }
            }

            ApplyConfigurationSnapshot(metadata.Divergence, metadata.AppliedQueueDescriptions,
                metadata.AppliedTopicNames);
            _topics.Clear();
            foreach (var topic in metadata.Topics)
            {
                _topics[topic.Name] = new TopicMetadata(
                    topic.Name,
                    topic.DescriptionXml,
                    topic.Configuration,
                    topic.IsConfigurationOwned);
            }

            RebuildForwardingIndex(metadata.Queues, _topics.Values);
            _versions.Clear();
            NamespaceName = metadata.NamespaceName;
        }
    }

    private static bool HasSnapshotDivergence(
        IReadOnlyList<MetadataDivergenceSnapshot> divergence,
        string topicName)
    {
        var topicKey = Normalize(topicName);
        return divergence.Any(entry => string.Equals(entry.TopicKey, topicKey, StringComparison.Ordinal));
    }

    private static void SaveRestoredTopic(
        SqliteTransaction transaction,
        MetadataTopicSnapshot topic,
        IReadOnlyDictionary<string, MessageQueueSnapshot> queueStates)
    {
        using (var saveTopic = transaction.Connection!.CreateCommand())
        {
            saveTopic.Transaction = transaction;
            saveTopic.CommandText = """
                INSERT INTO admin_topic_metadata (normalized_name, name, description_xml, last_activity_at)
                VALUES ($key, $name, $description, $activity);
                """;
            saveTopic.Parameters.AddWithValue("$key", Normalize(topic.Name));
            saveTopic.Parameters.AddWithValue("$name", topic.Name);
            saveTopic.Parameters.AddWithValue("$description", topic.DescriptionXml);
            saveTopic.Parameters.AddWithValue("$activity",
                ActivityObject(queueStates, Normalize(topic.Name), topic.LastActivity));
            saveTopic.ExecuteNonQuery();
        }

        for (var subscriptionIndex = 0; subscriptionIndex < topic.Configuration.Subscriptions.Count; subscriptionIndex++)
        {
            var subscription = topic.Configuration.Subscriptions[subscriptionIndex];
            var subscriptionKey = Normalize(subscription.Name);
            using (var saveSubscription = transaction.Connection!.CreateCommand())
            {
                saveSubscription.Transaction = transaction;
                saveSubscription.CommandText = """
                    INSERT INTO admin_subscription_metadata (
                        topic_key, normalized_name, name, description_xml, create_default_rule_when_empty, ordinal, last_activity_at)
                    VALUES ($topic, $key, $name, $description, $default, $ordinal, $activity);
                    """;
                saveSubscription.Parameters.AddWithValue("$topic", Normalize(topic.Name));
                saveSubscription.Parameters.AddWithValue("$key", subscriptionKey);
                saveSubscription.Parameters.AddWithValue("$name", subscription.Name);
                saveSubscription.Parameters.AddWithValue("$description",
                    SubscriptionRuleAdministration.SerializeSubscription(subscription));
                saveSubscription.Parameters.AddWithValue("$default", subscription.CreateDefaultRuleWhenEmpty ? 1 : 0);
                saveSubscription.Parameters.AddWithValue("$ordinal", subscriptionIndex);
                var storageKey = Normalize($"{topic.Name}/Subscriptions/{subscription.Name}");
                topic.SubscriptionActivity.TryGetValue(subscription.Name, out var activity);
                saveSubscription.Parameters.AddWithValue("$activity",
                    ActivityObject(queueStates, storageKey, activity));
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
                saveRule.Parameters.AddWithValue("$topic", Normalize(topic.Name));
                saveRule.Parameters.AddWithValue("$subscription", subscriptionKey);
                saveRule.Parameters.AddWithValue("$key", Normalize(rule.Name));
                saveRule.Parameters.AddWithValue("$name", rule.Name);
                saveRule.Parameters.AddWithValue("$description", SubscriptionRuleAdministration.SerializeRule(rule));
                saveRule.Parameters.AddWithValue("$ordinal", ruleIndex);
                saveRule.ExecuteNonQuery();
            }
        }
    }

    private static object ActivityTicks(
        IReadOnlyDictionary<string, MessageQueueSnapshot> queueStates,
        string storageKey,
        DateTimeOffset? fallback)
    {
        if (queueStates.TryGetValue(storageKey, out var state))
        {
            return state.LastActivityUtc.UtcTicks;
        }

        return fallback is { } activity ? activity.UtcTicks : DBNull.Value;
    }

    private static object ActivityObject(
        IReadOnlyDictionary<string, MessageQueueSnapshot> queueStates,
        string storageKey,
        DateTimeOffset? fallback) =>
        queueStates.ContainsKey(storageKey) || fallback is not null
            ? ActivityTicks(queueStates, storageKey, fallback)
            : DBNull.Value;

    private static void RestoreQueueTables(
        SqliteTransaction transaction,
        IReadOnlyDictionary<string, MessageQueueSnapshot> queueStates,
        IReadOnlyList<DuplicateHistoryEntry> duplicates)
    {
        using (var clear = transaction.Connection!.CreateCommand())
        {
            clear.Transaction = transaction;
            clear.CommandText = """
                DELETE FROM queue_messages;
                DELETE FROM queue_message_payloads;
                DELETE FROM queue_sequences;
                DELETE FROM duplicate_history;
                DELETE FROM queue_sessions;
                """;
            clear.ExecuteNonQuery();
        }

        using var insertSequence = transaction.Connection!.CreateCommand();
        insertSequence.Transaction = transaction;
        insertSequence.CommandText = """
            INSERT INTO queue_sequences (queue_name, last_value) VALUES ($queue, $last);
            """;
        insertSequence.Parameters.Add("$queue", SqliteType.Text);
        insertSequence.Parameters.Add("$last", SqliteType.Integer);

        using var insertMessage = transaction.Connection!.CreateCommand();
        insertMessage.Transaction = transaction;
        insertMessage.CommandText = """
            INSERT INTO queue_messages (
                queue_name, sequence_number, payload, message_id, content_type, correlation_id,
                subject, partition_key, session_id, time_to_live_ticks, user_properties, enqueued_at, expires_at,
                scheduled_for, state, delivery_count, lock_token, locked_until,
                dead_letter_reason, dead_letter_description)
            VALUES (
                $queue, $sequence, X'', $message_id, $content_type, $correlation_id,
                $subject, $partition_key, $session_id, $ttl, $user_properties, $enqueued_at, $expires_at,
                $scheduled_for, $state, $delivery_count, NULL, NULL,
                $dl_reason, $dl_description);
            """;
        AddMessageParameter(insertMessage, "$queue", SqliteType.Text);
        AddMessageParameter(insertMessage, "$sequence", SqliteType.Integer);
        AddMessageParameter(insertMessage, "$message_id", SqliteType.Text);
        AddMessageParameter(insertMessage, "$content_type", SqliteType.Text);
        AddMessageParameter(insertMessage, "$correlation_id", SqliteType.Text);
        AddMessageParameter(insertMessage, "$subject", SqliteType.Text);
        AddMessageParameter(insertMessage, "$partition_key", SqliteType.Text);
        AddMessageParameter(insertMessage, "$session_id", SqliteType.Text);
        AddMessageParameter(insertMessage, "$ttl", SqliteType.Integer);
        AddMessageParameter(insertMessage, "$user_properties", SqliteType.Text);
        AddMessageParameter(insertMessage, "$enqueued_at", SqliteType.Integer);
        AddMessageParameter(insertMessage, "$expires_at", SqliteType.Integer);
        AddMessageParameter(insertMessage, "$scheduled_for", SqliteType.Integer);
        AddMessageParameter(insertMessage, "$state", SqliteType.Integer);
        AddMessageParameter(insertMessage, "$delivery_count", SqliteType.Integer);
        AddMessageParameter(insertMessage, "$dl_reason", SqliteType.Text);
        AddMessageParameter(insertMessage, "$dl_description", SqliteType.Text);

        using var insertPayload = transaction.Connection!.CreateCommand();
        insertPayload.Transaction = transaction;
        insertPayload.CommandText = """
            INSERT INTO queue_message_payloads (queue_name, sequence_number, payload)
            VALUES ($queue, $sequence, $payload);
            """;
        AddMessageParameter(insertPayload, "$queue", SqliteType.Text);
        AddMessageParameter(insertPayload, "$sequence", SqliteType.Integer);
        AddMessageParameter(insertPayload, "$payload", SqliteType.Blob);

        using var insertSession = transaction.Connection!.CreateCommand();
        insertSession.Transaction = transaction;
        insertSession.CommandText = """
            INSERT INTO queue_sessions (queue_name, session_id, state, state_updated_at)
            VALUES ($queue, $session, $state, $updated);
            """;
        insertSession.Parameters.Add("$queue", SqliteType.Text);
        insertSession.Parameters.Add("$session", SqliteType.Text);
        insertSession.Parameters.Add("$state", SqliteType.Blob);
        insertSession.Parameters.Add("$updated", SqliteType.Integer);

        foreach (var pair in queueStates.OrderBy(item => item.Key, StringComparer.Ordinal))
        {
            var queueKey = pair.Key;
            var state = pair.Value;
            if (state.LastSequence != 0)
            {
                insertSequence.Parameters["$queue"].Value = queueKey;
                insertSequence.Parameters["$last"].Value = state.LastSequence;
                insertSequence.ExecuteNonQuery();
            }

            foreach (var loaded in state.Messages)
            {
                var message = loaded.Message;
                var messageState = message.State == MessageState.Locked ? MessageState.Active : message.State;
                var p = insertMessage.Parameters;
                p["$queue"].Value = queueKey;
                p["$sequence"].Value = loaded.SequenceNumber;
                p["$message_id"].Value = (object?)message.MessageId ?? DBNull.Value;
                p["$content_type"].Value = (object?)message.ContentType ?? DBNull.Value;
                p["$correlation_id"].Value = (object?)message.CorrelationId ?? DBNull.Value;
                p["$subject"].Value = (object?)message.Subject ?? DBNull.Value;
                p["$partition_key"].Value = (object?)message.PartitionKey ?? DBNull.Value;
                p["$session_id"].Value = (object?)message.SessionId ?? DBNull.Value;
                p["$ttl"].Value = message.TimeToLiveTicks is long ttl ? ttl : DBNull.Value;
                p["$user_properties"].Value = (object?)message.UserPropertiesJson ?? DBNull.Value;
                p["$enqueued_at"].Value = message.EnqueuedAt.UtcTicks;
                p["$expires_at"].Value = message.ExpiresAt is { } expires ? expires.UtcTicks : DBNull.Value;
                p["$scheduled_for"].Value = message.ScheduledFor is { } scheduled ? scheduled.UtcTicks : DBNull.Value;
                p["$state"].Value = (int)messageState;
                p["$delivery_count"].Value = message.DeliveryCount;
                p["$dl_reason"].Value = (object?)message.DeadLetterReason ?? DBNull.Value;
                p["$dl_description"].Value = (object?)message.DeadLetterDescription ?? DBNull.Value;
                insertMessage.ExecuteNonQuery();

                if (message.Payload.Length > 0)
                {
                    insertPayload.Parameters["$queue"].Value = queueKey;
                    insertPayload.Parameters["$sequence"].Value = loaded.SequenceNumber;
                    insertPayload.Parameters["$payload"].Value = message.Payload;
                    insertPayload.ExecuteNonQuery();
                }
            }

            foreach (var session in state.Sessions)
            {
                insertSession.Parameters["$queue"].Value = queueKey;
                insertSession.Parameters["$session"].Value = session.SessionId;
                insertSession.Parameters["$state"].Value = session.State is { } bytes ? bytes : DBNull.Value;
                insertSession.Parameters["$updated"].Value =
                    session.StateUpdatedAt is { } updated ? updated.UtcTicks : DBNull.Value;
                insertSession.ExecuteNonQuery();
            }
        }

        using var insertDuplicate = transaction.Connection!.CreateCommand();
        insertDuplicate.Transaction = transaction;
        insertDuplicate.CommandText = """
            INSERT INTO duplicate_history (entity_name, message_id, expires_at)
            VALUES ($entity, $message_id, $expires_at);
            """;
        insertDuplicate.Parameters.Add("$entity", SqliteType.Text);
        insertDuplicate.Parameters.Add("$message_id", SqliteType.Text);
        insertDuplicate.Parameters.Add("$expires_at", SqliteType.Integer);
        foreach (var duplicate in duplicates)
        {
            insertDuplicate.Parameters["$entity"].Value = duplicate.EntityName;
            insertDuplicate.Parameters["$message_id"].Value = duplicate.MessageId;
            insertDuplicate.Parameters["$expires_at"].Value = duplicate.ExpiresAt.UtcTicks;
            insertDuplicate.ExecuteNonQuery();
        }
    }

    private static void AddMessageParameter(SqliteCommand command, string name, SqliteType type)
    {
        var parameter = command.Parameters.Add(name, type);
        parameter.Value = DBNull.Value;
    }
}
