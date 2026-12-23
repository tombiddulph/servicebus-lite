using System.Globalization;
using Microsoft.Data.Sqlite;

namespace ServiceBusLite.Broker;

/// <summary>Durable snapshot of a message row, independent of its sequence number.</summary>
internal sealed record PersistedMessage(
    byte[] Payload,
    string? MessageId,
    string? ContentType,
    string? CorrelationId,
    string? Subject,
    string? PartitionKey,
    string? SessionId,
    long? TimeToLiveTicks,
    string? UserPropertiesJson,
    DateTimeOffset EnqueuedAt,
    DateTimeOffset? ExpiresAt,
    DateTimeOffset? ScheduledFor,
    MessageState State,
    int DeliveryCount,
    string? LockToken,
    DateTimeOffset? LockedUntil,
    string? DeadLetterReason,
    string? DeadLetterDescription);

/// <summary>A persisted message row paired with its sequence number.</summary>
internal sealed record LoadedMessage(long SequenceNumber, PersistedMessage Message);

/// <summary>Durable session state; session leases are held by live links only.</summary>
internal sealed record PersistedSession(string SessionId, byte[]? State, DateTimeOffset? StateUpdatedAt);

/// <summary>
/// Row-per-message SQLite store, keyed by queue name so several queues can share one file.
/// Every operation commits its own transaction before returning; sequence numbers are
/// allocated from a per-queue counter so they never repeat after a restart.
/// </summary>
internal sealed class SqliteQueueStore : IDisposable
{
    private const string Schema = """
        CREATE TABLE IF NOT EXISTS queue_sequences (
            queue_name TEXT PRIMARY KEY,
            last_value INTEGER NOT NULL
        ) WITHOUT ROWID;

        CREATE TABLE IF NOT EXISTS queue_messages (
            queue_name TEXT NOT NULL,
            sequence_number INTEGER NOT NULL,
            payload BLOB NOT NULL,
            message_id TEXT,
            content_type TEXT,
            correlation_id TEXT,
            subject TEXT,
            partition_key TEXT,
            session_id TEXT,
            time_to_live_ticks INTEGER,
            user_properties TEXT,
            enqueued_at TEXT NOT NULL,
            expires_at TEXT,
            scheduled_for TEXT,
            state INTEGER NOT NULL,
            delivery_count INTEGER NOT NULL,
            lock_token TEXT,
            locked_until TEXT,
            dead_letter_reason TEXT,
            dead_letter_description TEXT,
            PRIMARY KEY (queue_name, sequence_number)
        ) WITHOUT ROWID;

        CREATE INDEX IF NOT EXISTS ix_queue_messages_state
            ON queue_messages (queue_name, state);

        CREATE TABLE IF NOT EXISTS duplicate_history (
            entity_name TEXT NOT NULL,
            message_id TEXT NOT NULL,
            expires_at INTEGER NOT NULL,
            PRIMARY KEY (entity_name, message_id)
        ) WITHOUT ROWID;

        CREATE INDEX IF NOT EXISTS ix_duplicate_history_expires
            ON duplicate_history (expires_at);

        CREATE TABLE IF NOT EXISTS queue_sessions (
            queue_name TEXT NOT NULL,
            session_id TEXT NOT NULL,
            state BLOB,
            state_updated_at TEXT,
            PRIMARY KEY (queue_name, session_id)
        ) WITHOUT ROWID;
        """;

    private readonly object _gate = new();
    private readonly SqliteConnection _connection;
    private SqliteTransaction? _transaction;

    public SqliteQueueStore(string databasePath)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(databasePath);
        _connection = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = databasePath,
            Mode = SqliteOpenMode.ReadWriteCreate,
            Pooling = false,
            DefaultTimeout = 5,
        }.ToString());
        try
        {
            _connection.Open();
            using var command = _connection.CreateCommand();
            command.CommandText = "PRAGMA journal_mode=WAL;";
            command.ExecuteNonQuery();
            command.CommandText = "PRAGMA synchronous=FULL;";
            command.ExecuteNonQuery();
            EnsureSchema(_connection);
        }
        catch
        {
            _connection.Dispose();
            throw;
        }
    }

    internal static void EnsureSchema(SqliteConnection connection)
    {
        using var command = connection.CreateCommand();
        command.CommandText = Schema;
        command.ExecuteNonQuery();

        using var columns = connection.CreateCommand();
        columns.CommandText = "PRAGMA table_info(queue_messages);";
        var hasSessionId = false;
        using (var reader = columns.ExecuteReader())
        {
            while (reader.Read())
            {
                if (string.Equals(reader.GetString(1), "session_id", StringComparison.OrdinalIgnoreCase))
                {
                    hasSessionId = true;
                }
            }
        }
        if (!hasSessionId)
        {
            using var migrate = connection.CreateCommand();
            migrate.CommandText = "ALTER TABLE queue_messages ADD COLUMN session_id TEXT;";
            migrate.ExecuteNonQuery();
        }
    }

    /// <summary>
    /// Runs several store operations as one SQLite transaction. Calls made on the same
    /// thread join the active transaction instead of committing independently.
    /// </summary>
    public void RunInTransaction(Action action)
    {
        ArgumentNullException.ThrowIfNull(action);
        lock (_gate)
        {
            if (_transaction is not null)
            {
                throw new InvalidOperationException("A transaction is already active on this store.");
            }

            using var transaction = _connection.BeginTransaction();
            _transaction = transaction;
            try
            {
                action();
                transaction.Commit();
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
            finally
            {
                _transaction = null;
            }
        }
    }

    private T WithTransaction<T>(Func<SqliteTransaction, T> action)
    {
        if (_transaction is { } active)
        {
            return action(active);
        }

        using var transaction = _connection.BeginTransaction();
        var result = action(transaction);
        transaction.Commit();
        return result;
    }

    /// <summary>Inserts a new row, allocating the next sequence number. Returns zero when a duplicate probe rejects it.</summary>
    public long Insert(string queueName, PersistedMessage message, DuplicateProbe? duplicate = null)
    {
        lock (_gate)
        {
            return WithTransaction(transaction =>
            {
                if (duplicate is not null && !AcceptProbe(duplicate, transaction))
                {
                    return 0;
                }

                var sequence = AllocateSequence(queueName, transaction);
                InsertRow(transaction, queueName, sequence, message);
                return sequence;
            });
        }
    }

    /// <summary>Rewrites the mutable fields of an existing row in place.</summary>
    public void Update(string queueName, long sequence, PersistedMessage message)
        => UpdateBatch(queueName, [(sequence, message)]);

    public void UpdateBatch(string queueName, IReadOnlyList<(long Sequence, PersistedMessage Message)> messages)
    {
        lock (_gate)
        {
            WithTransaction(transaction =>
            {
                foreach (var (sequence, message) in messages)
                {
                    using var command = _connection.CreateCommand();
                    command.Transaction = transaction;
                    command.CommandText = """
                        UPDATE queue_messages SET
                            payload = $payload, message_id = $message_id, content_type = $content_type,
                            correlation_id = $correlation_id, subject = $subject, partition_key = $partition_key,
                            session_id = $session_id,
                            time_to_live_ticks = $ttl, user_properties = $user_properties, enqueued_at = $enqueued_at,
                            expires_at = $expires_at, scheduled_for = $scheduled_for, state = $state,
                            delivery_count = $delivery_count, lock_token = $lock_token, locked_until = $locked_until,
                            dead_letter_reason = $dl_reason, dead_letter_description = $dl_description
                        WHERE queue_name = $queue AND sequence_number = $sequence;
                        """;
                    BindParameters(command, queueName, sequence, message);
                    command.ExecuteNonQuery();
                }
                return true;
            });
        }
    }

    public void Delete(string queueName, long sequence)
        => DeleteBatch(queueName, [sequence]);

    public void DeleteBatch(string queueName, IReadOnlyList<long> sequences)
    {
        lock (_gate)
        {
            WithTransaction(transaction =>
            {
                using var command = _connection.CreateCommand();
                command.Transaction = transaction;
                command.CommandText = "DELETE FROM queue_messages WHERE queue_name = $queue AND sequence_number = $sequence;";
                command.Parameters.AddWithValue("$queue", queueName);
                var sequence = command.Parameters.Add("$sequence", SqliteType.Integer);
                foreach (var id in sequences)
                {
                    sequence.Value = id;
                    command.ExecuteNonQuery();
                }
                return true;
            });
        }
    }

    public List<long> DeleteAvailable(string queueName, IReadOnlyList<RemovalPreview.Candidate> candidates)
    {
        lock (_gate)
        {
            return WithTransaction(transaction =>
            {
                using var command = _connection.CreateCommand();
                command.Transaction = transaction;
                command.CommandText = """
                    DELETE FROM queue_messages
                    WHERE queue_name = $queue AND sequence_number = $sequence AND state = $active
                      AND delivery_count = $count AND enqueued_at = $enqueued AND lock_token IS NULL;
                    """;
                command.Parameters.AddWithValue("$queue", queueName);
                command.Parameters.AddWithValue("$active", (int)MessageState.Active);
                var sequence = command.Parameters.Add("$sequence", SqliteType.Integer);
                var count = command.Parameters.Add("$count", SqliteType.Integer);
                var enqueued = command.Parameters.Add("$enqueued", SqliteType.Text);
                var removed = new List<long>(candidates.Count);
                foreach (var item in candidates)
                {
                    sequence.Value = item.Sequence;
                    count.Value = item.DeliveryCount;
                    enqueued.Value = item.EnqueuedAt.ToString("O", CultureInfo.InvariantCulture);
                    if (command.ExecuteNonQuery() == 1)
                    {
                        removed.Add(item.Sequence);
                    }
                }
                return removed;
            });
        }
    }

    /// <summary>Atomically removes the source row and inserts a dead-lettered copy, returning its new sequence.</summary>
    public long MoveToDeadLetter(string sourceQueue, long sourceSequence, string dlqQueue, PersistedMessage message)
    {
        lock (_gate)
        {
            return WithTransaction(transaction =>
            {
                var sequence = AllocateSequence(dlqQueue, transaction);
                using (var remove = _connection.CreateCommand())
                {
                    remove.Transaction = transaction;
                    remove.CommandText = "DELETE FROM queue_messages WHERE queue_name = $queue AND sequence_number = $sequence;";
                    remove.Parameters.AddWithValue("$queue", sourceQueue);
                    remove.Parameters.AddWithValue("$sequence", sourceSequence);
                    remove.ExecuteNonQuery();
                }
                InsertRow(transaction, dlqQueue, sequence, message);
                return sequence;
            });
        }
    }

    /// <summary>Removes every stored message and resets the counter for a queue.</summary>
    public void DeleteAll(string queueName, string deadLetterQueue)
    {
        lock (_gate)
        {
            WithTransaction(transaction =>
            {
                DeleteAll(transaction, queueName, deadLetterQueue);
                return true;
            });
        }
    }

    public StoreBatchResult InsertBatch(IReadOnlyList<DuplicateProbe> probes, IReadOnlyList<StoreBatchInsert> messages,
        (string Queue, long Sequence)? consumed = null, bool keepConsumedWhenNoMessages = false)
    {
        lock (_gate)
        {
            var active = _transaction;
            using var owned = active is null ? _connection.BeginTransaction() : null;
            var transaction = active ?? owned!;
            var savepoint = active is not null && keepConsumedWhenNoMessages ? "forward_move" : null;
            if (savepoint is not null)
            {
                ExecuteSql(transaction, $"SAVEPOINT {savepoint};");
            }

            try
            {
                if (consumed is { } source && !keepConsumedWhenNoMessages)
                {
                    DeleteConsumed(transaction, source);
                }

                var accepted = new bool[probes.Count];
                for (var index = 0; index < probes.Count; index++)
                {
                    accepted[index] = probes[index].DependsOn is { } dependency && !accepted[dependency]
                        ? false
                        : AcceptProbe(probes[index], transaction);
                }

                var sequences = new long[messages.Count];
                var inserted = 0;
                for (var index = 0; index < messages.Count; index++)
                {
                    var item = messages[index];
                    if (item.ProbeIndex is { } probe && !accepted[probe])
                    {
                        continue;
                    }

                    sequences[index] = AllocateSequence(item.Queue, transaction);
                    InsertRow(transaction, item.Queue, sequences[index], item.Message);
                    inserted++;
                }

                var consumedRemoved = consumed is null;
                if (consumed is { } keptSource && keepConsumedWhenNoMessages)
                {
                    if (inserted == 0)
                    {
                        if (savepoint is not null)
                        {
                            ExecuteSql(transaction, $"ROLLBACK TO SAVEPOINT {savepoint};");
                            ExecuteSql(transaction, $"RELEASE SAVEPOINT {savepoint};");
                        }
                        else
                        {
                            owned?.Rollback();
                        }
                        return new StoreBatchResult(new long[messages.Count], accepted, ConsumedRemoved: false);
                    }
                    DeleteConsumed(transaction, keptSource);
                    consumedRemoved = true;
                }
                if (savepoint is not null)
                {
                    ExecuteSql(transaction, $"RELEASE SAVEPOINT {savepoint};");
                }

                owned?.Commit();
                return new StoreBatchResult(sequences, accepted, consumedRemoved);
            }
            catch
            {
                if (savepoint is not null)
                {
                    try
                    {
                        ExecuteSql(transaction, $"ROLLBACK TO SAVEPOINT {savepoint};");
                        ExecuteSql(transaction, $"RELEASE SAVEPOINT {savepoint};");
                    }
                    catch
                    {
                    }
                }
                throw;
            }
        }
    }

    private void ExecuteSql(SqliteTransaction transaction, string sql)
    {
        using var command = _connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    private void DeleteConsumed(SqliteTransaction transaction, (string Queue, long Sequence) source)
    {
        using var delete = _connection.CreateCommand();
        delete.Transaction = transaction;
        delete.CommandText = "DELETE FROM queue_messages WHERE queue_name = $queue AND sequence_number = $sequence;";
        delete.Parameters.AddWithValue("$queue", source.Queue);
        delete.Parameters.AddWithValue("$sequence", source.Sequence);
        if (delete.ExecuteNonQuery() != 1)
        {
            throw new InvalidOperationException("The scheduled message is no longer stored.");
        }
    }

    private bool AcceptProbe(DuplicateProbe probe, SqliteTransaction transaction)
    {
        using (var find = _connection.CreateCommand())
        {
            find.Transaction = transaction;
            find.CommandText = """
                SELECT expires_at FROM duplicate_history
                WHERE entity_name = $key AND message_id = $message_id;
                """;
            find.Parameters.AddWithValue("$key", probe.Key);
            find.Parameters.AddWithValue("$message_id", probe.MessageId);
            var existing = find.ExecuteScalar();
            if (existing is long expiresAt && expiresAt > probe.Now.UtcTicks)
            {
                return false;
            }
        }

        using (var prune = _connection.CreateCommand())
        {
            prune.Transaction = transaction;
            prune.CommandText = "DELETE FROM duplicate_history WHERE expires_at <= $now;";
            prune.Parameters.AddWithValue("$now", probe.Now.UtcTicks);
            prune.ExecuteNonQuery();
        }
        using (var record = _connection.CreateCommand())
        {
            record.Transaction = transaction;
            record.CommandText = """
                INSERT INTO duplicate_history (entity_name, message_id, expires_at)
                VALUES ($key, $message_id, $expires_at)
                ON CONFLICT(entity_name, message_id) DO UPDATE SET expires_at = excluded.expires_at;
                """;
            record.Parameters.AddWithValue("$key", probe.Key);
            record.Parameters.AddWithValue("$message_id", probe.MessageId);
            record.Parameters.AddWithValue("$expires_at", probe.ExpiresAt.UtcTicks);
            record.ExecuteNonQuery();
        }
        return true;
    }

    internal static void DeleteAll(SqliteTransaction transaction, string queueName, string deadLetterQueue)
    {
        using var command = transaction.Connection!.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = """
            DELETE FROM queue_messages WHERE queue_name IN ($queue, $dead_letters);
            DELETE FROM queue_sequences WHERE queue_name IN ($queue, $dead_letters);
            DELETE FROM duplicate_history WHERE entity_name IN ($queue, $dead_letters);
            DELETE FROM queue_sessions WHERE queue_name IN ($queue, $dead_letters);
            """;
        command.Parameters.AddWithValue("$queue", queueName);
        command.Parameters.AddWithValue("$dead_letters", deadLetterQueue);
        command.ExecuteNonQuery();
    }

    public IReadOnlyList<LoadedMessage> Load(string queueName)
    {
        lock (_gate)
        {
            using var command = _connection.CreateCommand();
            command.CommandText = """
                SELECT sequence_number, payload, message_id, content_type, correlation_id,
                       subject, partition_key, session_id, time_to_live_ticks, user_properties, enqueued_at,
                       expires_at, scheduled_for, state, delivery_count, lock_token, locked_until,
                       dead_letter_reason, dead_letter_description
                FROM queue_messages WHERE queue_name = $queue ORDER BY sequence_number;
                """;
            command.Parameters.AddWithValue("$queue", queueName);
            var rows = new List<LoadedMessage>();
            using var reader = command.ExecuteReader();
            while (reader.Read())
            {
                var sequence = reader.GetInt64(0);
                var message = new PersistedMessage(
                    reader.GetFieldValue<byte[]>(1),
                    ReadNullableString(reader, 2),
                    ReadNullableString(reader, 3),
                    ReadNullableString(reader, 4),
                    ReadNullableString(reader, 5),
                    ReadNullableString(reader, 6),
                    ReadNullableString(reader, 7),
                    reader.IsDBNull(8) ? null : reader.GetInt64(8),
                    ReadNullableString(reader, 9),
                    DateTimeOffset.Parse(reader.GetString(10), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind),
                    ReadNullableTime(reader, 11),
                    ReadNullableTime(reader, 12),
                    (MessageState)reader.GetInt32(13),
                    reader.GetInt32(14),
                    ReadNullableString(reader, 15),
                    ReadNullableTime(reader, 16),
                    ReadNullableString(reader, 17),
                    ReadNullableString(reader, 18));
                rows.Add(new LoadedMessage(sequence, message));
            }
            return rows;
        }
    }

    public IReadOnlyList<PersistedSession> LoadSessions(string queueName)
    {
        lock (_gate)
        {
            using var command = _connection.CreateCommand();
            command.CommandText = """
                SELECT session_id, state, state_updated_at
                FROM queue_sessions WHERE queue_name = $queue ORDER BY session_id;
                """;
            command.Parameters.AddWithValue("$queue", queueName);
            using var reader = command.ExecuteReader();
            var sessions = new List<PersistedSession>();
            while (reader.Read())
            {
                sessions.Add(new PersistedSession(
                    reader.GetString(0),
                    reader.IsDBNull(1) ? null : reader.GetFieldValue<byte[]>(1),
                    ReadNullableTime(reader, 2)));
            }
            return sessions;
        }
    }

    public void SaveSession(string queueName, string sessionId, byte[] state, DateTimeOffset updatedAt)
    {
        lock (_gate)
        {
            using var command = _connection.CreateCommand();
            command.CommandText = """
                INSERT INTO queue_sessions (queue_name, session_id, state, state_updated_at)
                VALUES ($queue, $session, $state, $updated)
                ON CONFLICT(queue_name, session_id) DO UPDATE SET
                    state = excluded.state, state_updated_at = excluded.state_updated_at;
                """;
            command.Parameters.AddWithValue("$queue", queueName);
            command.Parameters.AddWithValue("$session", sessionId);
            command.Parameters.AddWithValue("$state", state);
            command.Parameters.AddWithValue("$updated", updatedAt.ToString("O", CultureInfo.InvariantCulture));
            command.ExecuteNonQuery();
        }
    }

    public void DeleteSession(string queueName, string sessionId)
    {
        lock (_gate)
        {
            using var command = _connection.CreateCommand();
            command.CommandText = "DELETE FROM queue_sessions WHERE queue_name = $queue AND session_id = $session;";
            command.Parameters.AddWithValue("$queue", queueName);
            command.Parameters.AddWithValue("$session", sessionId);
            command.ExecuteNonQuery();
        }
    }

    public long GetLastSequence(string queueName)
    {
        lock (_gate)
        {
            using var command = _connection.CreateCommand();
            command.CommandText = "SELECT COALESCE(MAX(last_value), 0) FROM queue_sequences WHERE queue_name = $queue;";
            command.Parameters.AddWithValue("$queue", queueName);
            return Convert.ToInt64(command.ExecuteScalar(), CultureInfo.InvariantCulture);
        }
    }

    public void Dispose()
    {
        lock (_gate)
        {
            _connection.Dispose();
        }
    }

    private long AllocateSequence(string queueName, SqliteTransaction transaction)
    {
        using (var allocate = _connection.CreateCommand())
        {
            allocate.Transaction = transaction;
            allocate.CommandText = """
                INSERT INTO queue_sequences(queue_name, last_value)
                VALUES ($queue, 1)
                ON CONFLICT(queue_name) DO UPDATE SET last_value = last_value + 1;
                """;
            allocate.Parameters.AddWithValue("$queue", queueName);
            allocate.ExecuteNonQuery();
        }
        using var read = _connection.CreateCommand();
        read.Transaction = transaction;
        read.CommandText = "SELECT last_value FROM queue_sequences WHERE queue_name = $queue;";
        read.Parameters.AddWithValue("$queue", queueName);
        return Convert.ToInt64(read.ExecuteScalar(), CultureInfo.InvariantCulture);
    }

    private void InsertRow(SqliteTransaction transaction, string queueName, long sequence, PersistedMessage message)
    {
        using var command = _connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = """
            INSERT INTO queue_messages (
                queue_name, sequence_number, payload, message_id, content_type, correlation_id,
                subject, partition_key, session_id, time_to_live_ticks, user_properties, enqueued_at, expires_at,
                scheduled_for, state, delivery_count, lock_token, locked_until,
                dead_letter_reason, dead_letter_description)
            VALUES (
                $queue, $sequence, $payload, $message_id, $content_type, $correlation_id,
                $subject, $partition_key, $session_id, $ttl, $user_properties, $enqueued_at, $expires_at,
                $scheduled_for, $state, $delivery_count, $lock_token, $locked_until,
                $dl_reason, $dl_description);
            """;
        BindParameters(command, queueName, sequence, message);
        command.ExecuteNonQuery();
    }

    private static void BindParameters(SqliteCommand command, string queueName, long sequence, PersistedMessage message)
    {
        var p = command.Parameters;
        p.AddWithValue("$queue", queueName);
        p.AddWithValue("$sequence", sequence);
        p.AddWithValue("$payload", message.Payload);
        p.AddWithValue("$message_id", (object?)message.MessageId ?? DBNull.Value);
        p.AddWithValue("$content_type", (object?)message.ContentType ?? DBNull.Value);
        p.AddWithValue("$correlation_id", (object?)message.CorrelationId ?? DBNull.Value);
        p.AddWithValue("$subject", (object?)message.Subject ?? DBNull.Value);
        p.AddWithValue("$partition_key", (object?)message.PartitionKey ?? DBNull.Value);
        p.AddWithValue("$session_id", (object?)message.SessionId ?? DBNull.Value);
        p.AddWithValue("$ttl", (object?)message.TimeToLiveTicks ?? DBNull.Value);
        p.AddWithValue("$user_properties", (object?)message.UserPropertiesJson ?? DBNull.Value);
        p.AddWithValue("$enqueued_at", message.EnqueuedAt.ToString("O", CultureInfo.InvariantCulture));
        p.AddWithValue("$expires_at", message.ExpiresAt is DateTimeOffset expiresAt
            ? expiresAt.ToString("O", CultureInfo.InvariantCulture) : DBNull.Value);
        p.AddWithValue("$scheduled_for", message.ScheduledFor is DateTimeOffset scheduledFor
            ? scheduledFor.ToString("O", CultureInfo.InvariantCulture) : DBNull.Value);
        p.AddWithValue("$state", (int)message.State);
        p.AddWithValue("$delivery_count", message.DeliveryCount);
        p.AddWithValue("$lock_token", (object?)message.LockToken ?? DBNull.Value);
        p.AddWithValue("$locked_until", message.LockedUntil is DateTimeOffset lockedUntil
            ? lockedUntil.ToString("O", CultureInfo.InvariantCulture) : DBNull.Value);
        p.AddWithValue("$dl_reason", (object?)message.DeadLetterReason ?? DBNull.Value);
        p.AddWithValue("$dl_description", (object?)message.DeadLetterDescription ?? DBNull.Value);
    }

    private static string? ReadNullableString(SqliteDataReader reader, int ordinal) =>
        reader.IsDBNull(ordinal) ? null : reader.GetString(ordinal);

    private static DateTimeOffset? ReadNullableTime(SqliteDataReader reader, int ordinal) =>
        reader.IsDBNull(ordinal)
            ? null
            : DateTimeOffset.Parse(reader.GetString(ordinal), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);
}
